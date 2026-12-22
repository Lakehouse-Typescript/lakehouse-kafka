import assert from 'node:assert/strict';
import { test } from 'node:test';
import { KafkaLakehouseSink, runKafkaClientSink } from '../dist/index.js';

test('sizes native polls to the buffer and respects explicit overrides', async () => {
  for (const [options, expected] of [
    [{}, 5_000],
    [{ maxBufferedRecords: 12_000 }, 12_000],
    [{ maxBufferedRecords: 30_000 }, 20_000],
    [{ maxBufferedRecords: 12_000, consumerOptions: { maxPollRecords: 500 } }, 500],
  ]) {
    const controller = new AbortController();
    let nativeOptions;
    let polled;
    const firstPoll = new Promise((resolve) => { polled = resolve; });
    const client = {
      consumer(config) {
        nativeOptions = config;
        return {
          assignment: [],
          subscribe() {},
          async poll({ signal }) {
            polled();
            return new Promise((resolve, reject) => {
              if (signal.aborted) reject(signal.reason);
              else signal.addEventListener('abort', () => reject(signal.reason), { once: true });
            });
          },
          async seek() {},
          async commit() {},
          async close() {},
        };
      },
    };
    const sink = {
      async resolveSource() { return { topic: 'orders', groupId: 'sink', topicIdentity: 'orders' }; },
      async checkpoints() { return []; },
    };
    const running = runKafkaClientSink(client, sink, { ...options, signal: controller.signal });
    await firstPoll;
    assert.equal(nativeOptions.maxPollRecords, expected);
    controller.abort();
    await running;
  }
});

test('commits full native polls during a backlog', async () => {
  const controller = new AbortController();
  const total = 12_000;
  const source = { topic: 'orders', groupId: 'sink', topicIdentity: 'orders-v1' };
  const nextOffsets = new Map();
  const writes = [];
  const commits = [];
  const checkpoint = () => ({
    sink: 'memory', topicIdentity: source.topicIdentity, nextOffsets: new Map(nextOffsets),
    writerEpoch: 0n, initialized: true,
  });
  const sink = new KafkaLakehouseSink(source, [{
    adapter: {
      name: 'memory',
      async checkpoint() { return checkpoint(); },
      async writeBatch(records) {
        writes.push(records.length);
        nextOffsets.set(0, BigInt(records.at(-1).offset) + 1n);
        return { checkpoint: checkpoint(), insertedRows: records.length, commitId: 'write' };
      },
    },
    mapRecord: (record) => ({ offset: String(record.offset) }),
  }]);
  let position = 0;
  let assigned = false;
  const client = {
    consumer(options) {
      return {
        assignment: [{ topic: source.topic, partition: 0 }],
        subscribe() {},
        async poll({ signal }) {
          signal.throwIfAborted();
          if (!assigned) {
            assigned = true;
            await options.rebalanceListener.onPartitionsAssigned();
          }
          const count = Math.min(options.maxPollRecords, total - position);
          return Array.from({ length: count }, () => ({
            topic: source.topic, partition: 0, offset: BigInt(position++),
            timestamp: 0n, key: null, value: null, headers: [],
          }));
        },
        async seek(_partition, offset) { position = Number(offset); },
        async commit(offsets) {
          commits.push(offsets[0].offset);
          if (offsets[0].offset === BigInt(total)) controller.abort();
        },
        async close() {},
      };
    },
  };
  await runKafkaClientSink(client, sink, { signal: controller.signal, maxBatchWaitMs: 0 });
  assert.deepEqual(writes, [5_000, 5_000, 2_000]);
  assert.deepEqual(commits, [5_000n, 10_000n, 12_000n]);
});

test('flushes a partial batch promptly with the default wait', async () => {
  const controller = new AbortController();
  const deadline = setTimeout(() => controller.abort(new Error('Partial batch was not committed')), 5_000);
  const source = { topic: 'orders', groupId: 'sink', topicIdentity: 'orders-v1' };
  let next = 0n;
  let polled = false;
  const checkpoint = () => ({
    sink: 'memory', topicIdentity: source.topicIdentity, nextOffsets: new Map([[0, next]]),
    writerEpoch: 0n, initialized: true,
  });
  const sink = new KafkaLakehouseSink(source, [{
    adapter: {
      name: 'memory',
      async checkpoint() { return checkpoint(); },
      async writeBatch(records) {
        next = BigInt(records.at(-1).offset) + 1n;
        return { checkpoint: checkpoint(), insertedRows: records.length, commitId: 'write' };
      },
    },
    mapRecord: (record) => ({ offset: String(record.offset) }),
  }]);
  const client = {
    consumer(options) {
      return {
        assignment: [{ topic: source.topic, partition: 0 }],
        subscribe() {},
        async poll({ signal }) {
          signal.throwIfAborted();
          if (polled) return [];
          polled = true;
          await options.rebalanceListener.onPartitionsAssigned();
          return [{ topic: source.topic, partition: 0, offset: 0n, timestamp: 0n, key: null, value: null, headers: [] }];
        },
        async seek() {},
        async commit() { controller.abort(); },
        async close() {},
      };
    },
  };
  try {
    await runKafkaClientSink(client, sink, { signal: controller.signal });
    assert.equal(next, 1n);
  } finally {
    clearTimeout(deadline);
    controller.abort();
  }
});
