import assert from 'node:assert/strict';
import test from 'node:test';
import { runKafkaJsSink, SinkFanoutError } from '../dist/index.js';
import { createBatchBuffer } from '../dist/kafka-batch-buffer.js';
import { resolveDestinationRetry } from '../dist/destination-retry.js';
import { DeterministicTopic, FakeKafkaJsConsumer } from './support/fake-kafka.mjs';

const source = { topic: 'orders', groupId: 'orders-sink', sourceId: 'orders', topicIdentity: 'one' };
const retry = { initialBackoffMs: 1, maxRetries: 1 };

function batch(partition, value) {
  return {
    batch: { topic: 'orders', partition, messages: [{ offset: '0', value }] },
    isRunning: () => true,
    isStale: () => false,
    resolveOffset() {},
    async heartbeat() {},
  };
}

function runner() {
  const topic = new DeterministicTopic('orders', 'one');
  const consumer = new FakeKafkaJsConsumer(topic, []);
  consumer.events.REBALANCING = 'rebalance';
  const join = (...orders) => consumer.emit('group_join', { payload: { memberAssignment: { orders } } });
  const writes = [];
  const sink = {
    async resolveSource() { return { ...source, topicIdentity: topic.identity }; },
    async checkpoints() { return new Map(); },
    async processBatch(records, context) {
      writes.push([context.source.topicIdentity, records[0].value]);
      return { statuses: new Map(), safeOffsets: new Map([[records[0].partition, 1n]]) };
    },
  };
  return { topic, consumer, join, sink, writes };
}

test('batches waiting for a previous assignment stay out of the new one', async () => {
  const { consumer, join, sink, writes } = runner();
  consumer.run = async ({ eachBatch }) => {
    await join(0);
    const pending = eachBatch(batch(0, 'waiting'));
    await consumer.emit('rebalance');
    await pending;
    await eachBatch(batch(0, 'revoked'));
    await join(1);
    await eachBatch(batch(0, 'unassigned'));
    await eachBatch(batch(1, 'current'));
  };
  await runKafkaJsSink(consumer, sink, { maxBatchWaitMs: 0 });
  assert.deepEqual(writes, [['one', 'current']]);
  assert.deepEqual(consumer.commitCalls, [[{ topic: 'orders', partition: 1, offset: '1' }]]);
});

for (const maxRetries of [0, 1]) {
  test(`a late 503 from a revoked write leaves the new owner running (maxRetries=${maxRetries})`, async () => {
    const { consumer, join, sink, writes } = runner();
    const processBatch = sink.processBatch;
    const retries = [];
    sink.processBatch = async (records, context) => {
      const result = await processBatch(records, context);
      if (records[0].value === 'current') return result;
      if (writes.length === maxRetries + 1) {
        await consumer.emit('rebalance');
        await join(0);
      }
      throw Object.assign(new Error('temporary'), { status: 503 });
    };
    consumer.run = async ({ eachBatch }) => {
      await join(0);
      await eachBatch(batch(0, 'old'));
      await eachBatch(batch(0, 'current'));
    };
    await runKafkaJsSink(consumer, sink, {
      maxBatchWaitMs: 0,
      destinationRetry: { ...retry, maxRetries },
      onRetry: (event) => retries.push(event.retry),
    });
    assert.equal(retries.length, maxRetries);
    assert.equal(writes.length, maxRetries + 2);
    assert.deepEqual(consumer.commitCalls, [[{ topic: 'orders', partition: 0, offset: '1' }]]);
  });
}

test('revocation preserves permanent errors and uncertain commit outcomes', async () => {
  for (const error of [
    Object.assign(new Error('fenced'), { code: 'WRITER_FENCED' }),
    Object.assign(new Error('unknown commit'), { status: 503, code: 'COMMIT_STATE_UNKNOWN' }),
  ]) {
    const { consumer, join, sink } = runner();
    sink.processBatch = async () => {
      await consumer.emit('rebalance');
      await join(0);
      throw error;
    };
    consumer.run = async ({ eachBatch }) => {
      await join(0);
      await eachBatch(batch(0, 'old'));
    };
    await assert.rejects(runKafkaJsSink(consumer, sink, {
      maxBatchWaitMs: 0, destinationRetry: { maxRetries: 0 },
    }), (thrown) => thrown === error);
    assert.deepEqual(consumer.commitCalls, []);
  }
});

test('a topic recreated during retry starts from its own checkpoints', { timeout: 3000 }, async () => {
  const { topic, consumer, join, sink, writes } = runner();
  const processBatch = sink.processBatch;
  sink.processBatch = async (records, context) => {
    const result = await processBatch(records, context);
    if (writes.length === 1) throw Object.assign(new Error('temporary'), { status: 503 });
    return result;
  };
  consumer.run = async ({ eachBatch }) => {
    await join(0);
    await eachBatch(batch(0, 'old'));
    await eachBatch(batch(0, 'new'));
  };
  await runKafkaJsSink(consumer, sink, {
    maxBatchWaitMs: 0,
    destinationRetry: retry,
    async onRetry() {
      topic.recreate('two');
      await join(0);
    },
  });
  assert.deepEqual(writes, [['one', 'old'], ['two', 'new']]);
  assert.deepEqual(consumer.commitCalls, [[{ topic: 'orders', partition: 0, offset: '1' }]]);
});

test('a late write from a replaced topic leaves the current assignment intact', { timeout: 3000 }, async () => {
  const { topic, consumer, join, sink, writes } = runner();
  const started = Promise.withResolvers();
  const finish = Promise.withResolvers();
  const processBatch = sink.processBatch;
  sink.processBatch = async (records, context) => {
    const result = await processBatch(records, context);
    if (context.source.topicIdentity === 'one') {
      started.resolve();
      await finish.promise;
      result.statuses.set('sink', { checkpoint: { nextOffsets: new Map([[0, 1n]]) } });
    } else {
      assert.equal(context.checkpoints.size, 0);
    }
    return result;
  };
  consumer.run = async ({ eachBatch }) => {
    await join(0, 1);
    const old = eachBatch(batch(0, 'old'));
    await started.promise;
    topic.recreate('two');
    await eachBatch(batch(1, 'detect change'));
    finish.resolve();
    await old;
    await eachBatch(batch(0, 'new'));
  };
  await runKafkaJsSink(consumer, sink, { maxBatchWaitMs: 0 });
  assert.deepEqual(writes, [['one', 'old'], ['two', 'new']]);
  assert.deepEqual(consumer.commitCalls, [[{ topic: 'orders', partition: 0, offset: '1' }]]);
});

function bufferWith(processBatch, options = {}) {
  return createBatchBuffer({
    sink: { processBatch },
    source: () => source,
    maxWaitMs: 1000,
    maxRecords: 2,
    checkpoints: new Map(),
    destinationRetry: resolveDestinationRetry(retry),
    commitOffsets: async () => assert.fail('unexpected group commit'),
    ...options,
  });
}

function enqueuePair(buffer, resolved, stale = () => false) {
  return Promise.all([0, 1].map((partition) => buffer.enqueue({
    records: [{ topic: 'orders', partition, offset: '0' }],
    payload: {
      ...batch(partition),
      isStale: () => stale(partition),
      resolveThrough() { resolved.push(partition); },
    },
  })));
}

test('the retry limit still applies when a partition remains current', async () => {
  const temporary = Object.assign(new Error('temporary'), { status: 503 });
  const resolved = [];
  let attempts = 0;
  const buffer = bufferWith(async () => {
    attempts++;
    throw temporary;
  });
  await assert.rejects(enqueuePair(buffer, resolved, (partition) => attempts > 0 && partition === 0),
    (error) => error === temporary);
  assert.equal(attempts, 2);
  assert.deepEqual(resolved, []);
});

test('a surviving partition retries with partial destination checkpoints', async () => {
  const resolved = [];
  const commits = [];
  const checkpoint = { nextOffsets: new Map([[0, 1n], [1, 1n]]) };
  let attempts = 0;
  let stale = false;
  const buffer = bufferWith(async (records, context) => {
    if (++attempts === 1) {
      throw new SinkFanoutError(new Map([
        ['iceberg', { confirmed: true, checkpoint }],
        ['delta', { confirmed: false, error: { status: 503 } }],
      ]));
    }
    assert.deepEqual(records.map((record) => record.partition), [1]);
    assert.equal(context.checkpoints.get('iceberg'), checkpoint);
    return { statuses: new Map(), safeOffsets: new Map([[1, 1n]]) };
  }, {
    onRetry() { stale = true; },
    async commitOffsets(offsets) { commits.push(offsets); },
  });
  await enqueuePair(buffer, resolved, (partition) => stale && partition === 0);
  assert.equal(attempts, 2);
  assert.deepEqual(resolved, [1]);
  assert.deepEqual(commits, [[{ topic: 'orders', partition: 1, offset: '1' }]]);
});

test('a missing checkpoint leaves every partition unresolved', async () => {
  const resolved = [];
  const buffer = bufferWith(async () => ({ statuses: new Map(), safeOffsets: new Map([[0, 1n]]) }));
  await assert.rejects(enqueuePair(buffer, resolved), { code: 'INVALID_CHECKPOINT' });
  assert.deepEqual(resolved, []);
});

test('closing the buffer during progress stops acknowledgements', async () => {
  const resolved = [];
  const closed = new Error('closed');
  const buffer = bufferWith(async () => ({
    statuses: new Map(), safeOffsets: new Map([[0, 1n], [1, 1n]]),
  }), { onProgress: () => buffer.close(closed) });
  await assert.rejects(enqueuePair(buffer, resolved), closed);
  assert.deepEqual(resolved, []);
});
