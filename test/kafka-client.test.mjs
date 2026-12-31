import assert from 'node:assert/strict';
import test from 'node:test';
import {
  KafkaLakehouseSink,
  kafkaPlatformOffsetBounds,
  kafkaPlatformOffsetsAtTimestamp,
  runKafkaClientSink,
} from '../dist/index.js';

const source = {
  topic: 'orders',
  groupId: 'orders-sink',
  topicIdentity: 'topic-incarnation-1',
};

function deferred() {
  let resolve;
  let reject;
  const promise = new Promise((resolvePromise, rejectPromise) => {
    resolve = resolvePromise;
    reject = rejectPromise;
  });
  return { promise, resolve, reject };
}

function makeSink(observedRecords = []) {
  let nextOffsets = new Map();
  const adapter = {
    name: 'memory',
    async checkpoint() {
      return {
        sink: 'memory',
        topicIdentity: source.topicIdentity,
        nextOffsets: new Map(nextOffsets),
        writerEpoch: 0n,
        initialized: true,
      };
    },
    async writeBatch(records, rows) {
      for (const record of records) {
        const next = BigInt(record.offset) + 1n;
        if (next > (nextOffsets.get(record.partition) ?? 0n)) {
          nextOffsets.set(record.partition, next);
        }
      }
      return {
        checkpoint: await this.checkpoint(),
        insertedRows: rows.length,
        commitId: 'memory-commit',
      };
    },
  };
  return new KafkaLakehouseSink(source, [{
    adapter,
    mapRecord(record) {
      observedRecords.push(record);
      return { value: record.value };
    },
  }]);
}

function makeNativeClient({ records = [], pollError, seekPromise, closeError, assignment = [{
  topic: source.topic,
  partition: 0,
}] } = {}) {
  const state = {
    nativeOptions: undefined,
    subscribedTopics: undefined,
    commits: [],
    seeks: [],
    closeCalls: 0,
    clientDisconnectCalls: 0,
    firstPollReturned: deferred(),
    committed: deferred(),
  };
  let assigned = false;
  let delivered = false;
  const consumer = {
    assignment,
    subscribe(topics) {
      state.subscribedTopics = [...topics];
    },
    async poll({ signal } = {}) {
      if (!assigned) {
        assigned = true;
        await state.nativeOptions.rebalanceListener.onPartitionsAssigned?.(assignment);
      }
      if (pollError) throw pollError;
      if (!delivered) {
        delivered = true;
        state.firstPollReturned.resolve();
        return records;
      }
      if (!signal) throw new Error('The runner must pass an abort signal to poll');
      return new Promise((resolve, reject) => {
        const onAbort = () => {
          signal.removeEventListener('abort', onAbort);
          reject(signal.reason ?? new Error('poll aborted'));
        };
        if (signal.aborted) onAbort();
        else signal.addEventListener('abort', onAbort, { once: true });
      });
    },
    seek(partition, offset, leaderEpoch) {
      state.seeks.push({ ...partition, offset, leaderEpoch });
      return seekPromise ?? Promise.resolve();
    },
    async commit(offsets) {
      const committed = offsets.map((offset) => ({ ...offset }));
      state.commits.push(committed);
      state.committed.resolve(committed);
    },
    async close() {
      state.closeCalls += 1;
      if (closeError) throw closeError;
    },
  };
  const client = {
    consumer(options) {
      state.nativeOptions = options;
      return consumer;
    },
    disconnect() {
      state.clientDisconnectCalls += 1;
    },
  };
  return { client, state };
}

test('Kafka Platform runner applies async assignment seeks before writing and preserves headers', async () => {
  const seek = deferred();
  const observed = [];
  const record = {
    topic: source.topic,
    partition: 0,
    offset: 5n,
    timestamp: 1_700_000_000_000n,
    key: Uint8Array.of(1),
    value: Uint8Array.of(2),
    headers: [
      { key: 'trace', value: null },
      { key: 'trace', value: Uint8Array.of(3) },
    ],
  };
  const { client, state } = makeNativeClient({ records: [record], seekPromise: seek.promise });
  const controller = new AbortController();
  const unsafeOverrides = () => assert.fail('Caller rebalance callback must not replace the runner');
  const run = runKafkaClientSink(client, makeSink(observed), {
    signal: controller.signal,
    initialOffset: 'earliest',
    initialOffsets: new Map([[0, 5n]]),
    maxBatchWaitMs: 0,
    consumerOptions: {
      groupProtocol: 'classic',
      groupId: 'caller-override',
      fetchRetryTimeoutMs: 15_000,
      autoOffsetReset: 'latest',
      enableAutoCommit: true,
      autoCommitIntervalMs: 100,
      rebalanceListener: { onPartitionsAssigned: unsafeOverrides },
    },
  });

  await state.firstPollReturned.promise;
  assert.deepEqual(state.subscribedTopics, [source.topic]);
  assert.equal(state.nativeOptions.groupId, source.groupId);
  assert.equal(state.nativeOptions.fetchRetryTimeoutMs, 15_000);
  assert.equal(state.nativeOptions.autoOffsetReset, 'earliest');
  assert.equal(state.nativeOptions.enableAutoCommit, false);
  assert.equal(Object.hasOwn(state.nativeOptions, 'autoCommitIntervalMs'), false);
  assert.notEqual(state.nativeOptions.rebalanceListener.onPartitionsAssigned, unsafeOverrides);
  assert.deepEqual(state.seeks.map(({ offset }) => offset), [5n]);
  assert.equal(observed.length, 0);

  seek.resolve();
  const committed = await state.committed.promise;
  controller.abort();
  await run;

  assert.equal(observed.length, 1);
  assert.deepEqual(observed[0].headers.trace[0], null);
  assert.deepEqual([...observed[0].headers.trace[1]], [3]);
  assert.deepEqual(committed, [{ topic: source.topic, partition: 0, offset: 6n }]);
  assert.equal(state.closeCalls, 1);
  assert.equal(state.clientDisconnectCalls, 0);
});

test('Kafka Platform poll failures reject the runner and close its consumer', async () => {
  const failure = new Error('poll failed');
  const { client, state } = makeNativeClient({
    pollError: failure,
    closeError: new Error('close failed after poll failure'),
  });

  await assert.rejects(
    runKafkaClientSink(client, makeSink(), { signal: new AbortController().signal }),
    (error) => error === failure,
  );

  assert.equal(state.commits.length, 0);
  assert.equal(state.closeCalls, 2);
  assert.equal(state.clientDisconnectCalls, 0);
});

test('Kafka Platform runner stops idle multi-partition polling on abort', async () => {
  const { client, state } = makeNativeClient({
    assignment: [
      { topic: source.topic, partition: 0 },
      { topic: source.topic, partition: 1 },
    ],
  });
  const controller = new AbortController();
  const run = runKafkaClientSink(client, makeSink(), {
    signal: controller.signal,
    fromBeginning: false,
    maxBatchWaitMs: 0,
    fetchOffsetBounds: async () => [
      { partition: 0, low: 0n, high: 5n },
      { partition: 1, low: 0n, high: 6n },
    ],
  });

  await state.firstPollReturned.promise;
  assert.equal(state.nativeOptions.autoOffsetReset, 'latest');
  assert.deepEqual(state.seeks.map(({ partition, offset }) => [partition, offset]), [
    [0, 5n],
    [1, 6n],
  ]);
  controller.abort();
  await run;

  assert.equal(state.commits.length, 0);
  assert.equal(state.closeCalls, 1);
});

test('Kafka Platform runner omits empty headers when mapping records', async () => {
  const observed = [];
  const { client, state } = makeNativeClient({ records: [{
    topic: source.topic,
    partition: 0,
    offset: 0n,
    timestamp: 1_700_000_000_000n,
    key: null,
    value: Uint8Array.of(2),
    headers: [],
  }] });
  const controller = new AbortController();
  const run = runKafkaClientSink(client, makeSink(observed), {
    signal: controller.signal,
    maxBatchWaitMs: 0,
  });

  await state.committed.promise;
  controller.abort();
  await run;

  assert.equal(observed.length, 1);
  assert.equal(observed[0].headers, undefined);
});

test('a partial native poll flushes each concurrent group without waiting for the batch timer', async () => {
  const assignment = [0, 1, 2].map((partition) => ({ topic: source.topic, partition }));
  const records = assignment.map((entry) => ({
    ...entry, offset: 0n, timestamp: 1n, key: null, value: Uint8Array.of(entry.partition), headers: [],
  }));
  const { client, state } = makeNativeClient({ assignment, records });
  const controller = new AbortController();
  const run = runKafkaClientSink(client, makeSink(), {
    signal: controller.signal,
    maxBatchWaitMs: 60_000,
    partitionsConsumedConcurrently: 2,
  });
  try {
    await state.firstPollReturned.promise;
    // All operations in this fixture are microtasks. No clock advance should be necessary.
    await new Promise((resolve) => setImmediate(resolve));
    assert.deepEqual(state.commits.map((batch) => batch.map(({ partition }) => partition)), [[0, 1], [2]]);
    assert.ok(state.commits.flat().every(({ offset }) => offset === 1n));
  } finally {
    controller.abort();
    await run;
  }
});

test('a skipped partition does not strand a ready partition in the same native poll', async () => {
  const assignment = [{ topic: source.topic, partition: 0 }];
  const records = [0, 1].map((partition) => ({
    topic: source.topic, partition, offset: 0n, timestamp: 1n, key: null, value: null, headers: [],
  }));
  const { client, state } = makeNativeClient({ assignment, records });
  const controller = new AbortController();
  const run = runKafkaClientSink(client, makeSink(), {
    signal: controller.signal, maxBatchWaitMs: 60_000, partitionsConsumedConcurrently: 2,
  });
  try {
    await state.firstPollReturned.promise;
    await new Promise((resolve) => setImmediate(resolve));
    assert.deepEqual(state.commits, [[{ topic: source.topic, partition: 0, offset: 1n }]]);
  } finally {
    controller.abort();
    await run;
  }
});

test('Kafka Platform runner groups records from the same partition into one batch', async () => {
  const observed = [];
  const { client, state } = makeNativeClient({ records: [
    {
      topic: source.topic,
      partition: 0,
      offset: 0n,
      timestamp: 1_700_000_000_000n,
      key: null,
      value: Uint8Array.of(2),
      headers: [],
    },
    {
      topic: source.topic,
      partition: 0,
      offset: 1n,
      timestamp: 1_700_000_000_001n,
      key: Uint8Array.of(3),
      value: Uint8Array.of(4),
      headers: [{ key: 'trace', value: Uint8Array.of(5) }],
    },
  ] });
  const controller = new AbortController();
  const run = runKafkaClientSink(client, makeSink(observed), {
    signal: controller.signal,
    maxBatchWaitMs: 0,
    maxBufferedRecords: 2,
  });

  const committed = await state.committed.promise;
  controller.abort();
  await run;

  assert.deepEqual(observed.map(({ offset }) => String(offset)), ['0', '1']);
  assert.deepEqual(observed[0].headers, undefined);
  assert.deepEqual([...observed[1].headers.trace], [5]);
  assert.deepEqual(committed, [{ topic: source.topic, partition: 0, offset: 2n }]);
});

test('Kafka Platform runner accepts revoked and lost partition callbacks', async () => {
  const { client, state } = makeNativeClient();
  const controller = new AbortController();
  const run = runKafkaClientSink(client, makeSink(), { signal: controller.signal });

  await state.firstPollReturned.promise;
  await state.nativeOptions.rebalanceListener.onPartitionsRevoked();
  await state.nativeOptions.rebalanceListener.onPartitionsLost([
    { topic: source.topic, partition: 0 },
  ]);
  controller.abort();
  await run;

  assert.equal(state.closeCalls, 1);
});

test('Kafka Platform runner exits if aborted before or during source resolution', async () => {
  let consumerCreations = 0;
  const client = {
    consumer() {
      consumerCreations += 1;
      throw new Error('an aborted runner must not create a consumer');
    },
  };
  const aborted = new AbortController();
  aborted.abort();
  let sourceLookups = 0;
  await runKafkaClientSink(client, {
    async resolveSource() {
      sourceLookups += 1;
      throw new Error('an already-aborted runner must not resolve its source');
    },
  }, { signal: aborted.signal });
  assert.equal(sourceLookups, 0);

  const resolving = deferred();
  const controller = new AbortController();
  const run = runKafkaClientSink(client, {
    resolveSource: () => resolving.promise,
  }, { signal: controller.signal });
  controller.abort();
  resolving.resolve({ topic: source.topic, groupId: source.groupId, topicIdentity: source.topicIdentity });
  await run;
  assert.equal(consumerCreations, 0);
});

test('Kafka Platform runner reports a consumer close failure without a primary error', async () => {
  const closeError = new Error('consumer close failed');
  const { client, state } = makeNativeClient({ closeError });
  const controller = new AbortController();
  const run = runKafkaClientSink(client, makeSink(), {
    signal: controller.signal,
    maxBatchWaitMs: 0,
  });

  await state.firstPollReturned.promise;
  controller.abort();
  await assert.rejects(run, (error) => error === closeError);
  assert.equal(state.closeCalls, 2);
});

test('Kafka Platform offset bounds helper adapts admin results', async () => {
  const calls = [];
  const fetchOffsetBounds = kafkaPlatformOffsetBounds({
    topics: {
      async fetchOffsetBounds(topic) {
        calls.push(topic);
        return [{ partition: 1, low: 8n, high: 13n }];
      },
    },
  });
  assert.deepEqual(await fetchOffsetBounds('orders'), [
    { partition: 1, low: 8n, high: 13n },
  ]);
  assert.deepEqual(calls, ['orders']);
});

test('Kafka Platform timestamp helper uses the admin topics receiver', async () => {
  const calls = [];
  const topics = {
    async fetchOffsetsAtTimestamp(topic, timestamp) {
      calls.push({ topic, timestamp, receiver: this });
      return [{ partition: 1, offset: 12n }];
    },
  };
  const fetchOffsetsAtTimestamp = kafkaPlatformOffsetsAtTimestamp({
    topics,
  });
  assert.deepEqual(await fetchOffsetsAtTimestamp('orders', 123n), [
    { partition: 1, offset: 12n },
  ]);
  assert.equal(calls[0].topic, 'orders');
  assert.equal(calls[0].timestamp, 123n);
  assert.equal(calls[0].receiver, topics);
  assert.throws(() => kafkaPlatformOffsetsAtTimestamp({ topics: {} })('orders', 123n),
    /does not support timestamp offset lookups/u);
});

test('Kafka Platform runner gets timestamp lookbacks from its admin client', async () => {
  const observed = [];
  const calls = [];
  const { client, state } = makeNativeClient({ records: [{
    topic: source.topic,
    partition: 0,
    offset: 5n,
    timestamp: 1_700_000_000_000n,
    key: null,
    value: Uint8Array.of(2),
    headers: [],
  }] });
  client.admin = {
    topics: {
      async fetchOffsetsAtTimestamp(topic, timestamp) {
        calls.push({ topic, timestamp });
        return [{ partition: 0, offset: 5n }];
      },
    },
  };
  const controller = new AbortController();
  const startedAt = Date.now();
  const run = runKafkaClientSink(client, makeSink(observed), {
    signal: controller.signal,
    initialOffset: 'by_duration:PT15M',
    maxBatchWaitMs: 0,
  });

  await state.committed.promise;
  controller.abort();
  await run;

  assert.deepEqual(state.seeks.map(({ offset }) => offset), [5n]);
  assert.equal(calls.length, 1);
  assert.equal(calls[0].topic, source.topic);
  assert.ok(calls[0].timestamp >= BigInt(startedAt - 15 * 60_000));
  assert.ok(calls[0].timestamp <= BigInt(Date.now() - 15 * 60_000));
  assert.equal(observed.length, 1);
});
