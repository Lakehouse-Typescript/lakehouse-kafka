import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaLakehouseSink, runKafkaClientSink } from '../dist/index.js';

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

function makeNativeClient({ records = [], pollError, seekPromise, assignment = [{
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
      autoOffsetReset: 'latest',
      autoCommitIntervalMs: 100,
      rebalanceListener: { onPartitionsAssigned: unsafeOverrides },
    },
  });

  await state.firstPollReturned.promise;
  assert.deepEqual(state.subscribedTopics, [source.topic]);
  assert.equal(state.nativeOptions.groupId, source.groupId);
  assert.equal(state.nativeOptions.autoOffsetReset, 'earliest');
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
  const { client, state } = makeNativeClient({ pollError: failure });

  await assert.rejects(
    runKafkaClientSink(client, makeSink(), { signal: new AbortController().signal }),
    (error) => error === failure,
  );

  assert.equal(state.commits.length, 0);
  assert.equal(state.closeCalls, 1);
  assert.equal(state.clientDisconnectCalls, 0);
});
