import assert from 'node:assert/strict';
import test from 'node:test';
import { IcebergSinkAdapter, KafkaLakehouseSink, SinkFanoutError, runKafkaJsSink, schemaRegistryMapper } from '../dist/index.js';
import { createBatchBuffer } from '../dist/kafka-batch-buffer.js';
import { resolveDestinationRetry } from '../dist/destination-retry.js';
import { DeterministicTopic, FakeKafkaJsConsumer } from './support/fake-kafka.mjs';

const source = { topic: 'orders', topicIdentity: 'v1', groupId: 'writer' };
const tables = ['orders', 'ledger'].map((name) => ({
  name, identifier: { namespace: ['sales'], name },
  mapRecord: (record) => ({ id: BigInt(record.offset) }),
}));
const records = [0n, 1n, 2n].map((offset) => ({
  topic: 'orders', partition: 0, offset, value: offset,
}));

function sink(catalog, options, targets = tables) {
  return KafkaLakehouseSink.atomicIceberg(source, catalog, targets, options);
}

function failure(code) {
  return (error) => {
    assert.ok(error instanceof SinkFanoutError);
    assert.equal(error.statuses.size, 2);
    for (const status of error.statuses.values()) {
      assert.equal(status.state, 'failed');
      assert.equal(status.error.code, code);
    }
    return true;
  };
}

// Keep draft state separate so tests can inject failures on either side of publication.
class Catalog {
  attempts = 0;
  published = new Map(tables.map(({ name }) => [name, {
    metadata: { snapshots: [], properties: {}, 'table-uuid': name }, rows: [],
  }]));

  async loadTableMetadata({ name }) {
    if (this.readError) throw this.readError;
    return this.published.get(name);
  }

  async transaction(ids, work, options) {
    assert.deepEqual(ids, tables.map(({ identifier }) => identifier));
    assert.equal(options.retries, 0);
    assert.equal(typeof options.verificationSignal, 'function');
    const attempt = ++this.attempts;
    const drafts = structuredClone(this.published);
    await work({
      table: ({ name }) => {
        const table = drafts.get(name);
        const { metadata } = table;
        return {
          table,
          append: async (rows, { snapshotSummary, commitEmpty }) => {
            if (rows.length === 0) {
              assert.equal(commitEmpty, true);
              if (this.ignoreEmpty) return;
            }
            table.rows.push(...rows);
            const id = BigInt(metadata.snapshots.length + 1);
            metadata.snapshots.push({
              'snapshot-id': id, 'parent-snapshot-id': metadata['current-snapshot-id'],
              summary: snapshotSummary,
            });
            metadata['current-snapshot-id'] = id;
          },
          updateProperties: (updates) => Object.assign(metadata.properties, updates),
        };
      },
    });
    await this.beforeCommit?.(attempt, drafts);
    this.published = drafts;
    await this.afterCommit?.(attempt);
  }
}

test('atomic Iceberg validates the group before starting any write', () => {
  const catalog = new Catalog();
  const invalid = { code: 'INVALID_ARGUMENT' };
  assert.throws(() => sink({}), invalid);
  assert.throws(() => sink(catalog, {}, [tables[0], { mapRecord: () => ({}) }]), invalid);
  assert.throws(() => sink(catalog, {}, tables.slice(0, 1)), invalid);
  assert.throws(() => sink(catalog, {}, [tables[0], { ...tables[0], name: 'alias' }]), invalid);
  assert.throws(() => sink(catalog, {}, [tables[0], { ...tables[1], name: 'orders' }]), invalid);
  assert.throws(() => sink(catalog, { conflictRetries: -1 }), invalid);
  assert.equal(catalog.attempts, 0);
});

test('a single-table catalog cannot silently downgrade an atomic write', async () => {
  const catalog = new Catalog();
  catalog.transaction = async (_, work) => work({ table: { metadata: {} } });
  await assert.rejects(sink(catalog).processBatch(records), failure('INVALID_ARGUMENT'));
  catalog.transaction = async () => {};
  await assert.rejects(sink(catalog).processBatch(records), failure('INVALID_CHECKPOINT'));
});

test('a conflict restages every table against fresh checkpoints without remapping', async () => {
  const catalog = new Catalog();
  let mappings = 0;
  catalog.beforeCommit = async (attempt) => {
    if (attempt !== 1) return;
    await sink(catalog).processBatch(records.slice(0, 1));
    throw { icebergCode: 'COMMIT_CONFLICT' };
  };
  const writer = sink(catalog, { conflictRetries: 1 }, tables.map((table) => ({
    ...table, mapRecord(record) { mappings++; return table.mapRecord(record); },
  })));
  const result = await writer.processBatch([...records, ...records]);
  assert.equal(mappings, 6);
  assert.equal(catalog.attempts, 3);
  assert.equal(result.safeOffsets.get(0), 3n);
  for (const [name, table] of catalog.published) {
    assert.equal(result.statuses.get(name).insertedRows, 2);
    assert.deepEqual(table.rows.map(({ id }) => id), [0n, 1n, 2n]);
  }
});

test('a concurrent commit covering every row becomes a no-op on retry', async () => {
  const catalog = new Catalog();
  catalog.beforeCommit = async (attempt) => {
    if (attempt !== 1) return;
    await sink(catalog).processBatch(records);
    throw { code: 'COMMIT_CONFLICT' };
  };
  const result = await sink(catalog).processBatch(records);
  for (const status of result.statuses.values()) assert.equal(status.insertedRows, 0);
  for (const table of catalog.published.values()) assert.equal(table.metadata.snapshots.length, 1);
});

test('atomic transaction retry respects a new writer epoch and a zero retry limit', async () => {
  const catalog = new Catalog();
  catalog.beforeCommit = async (attempt) => {
    if (attempt !== 1) return;
    await sink(catalog, { writerEpoch: 2n }).processBatch(records.slice(0, 1));
    throw { code: 'COMMIT_CONFLICT' };
  };
  await assert.rejects(sink(catalog).processBatch(records), failure('WRITER_FENCED'));
  assert.equal(catalog.attempts, 3);
  catalog.beforeCommit = () => { throw { code: 'COMMIT_CONFLICT' }; };
  await assert.rejects(sink(catalog, { writerEpoch: 2n, conflictRetries: 0 }).processBatch(records),
    failure('COMMIT_CONFLICT'));
  assert.equal(catalog.attempts, 4);
  for (const table of catalog.published.values()) assert.equal(table.rows.length, 1);
});

test('a lost acknowledgement confirms only when every table covers the batch', async () => {
  const catalog = new Catalog();
  catalog.afterCommit = () => { throw { code: 'COMMIT_STATE_UNKNOWN' }; };
  const result = await sink(catalog).processBatch(records);
  assert.equal(result.safeOffsets.get(0), 3n);
  for (const status of result.statuses.values()) assert.equal(status.insertedRows, 0);
  assert.equal(catalog.attempts, 1);
  const replay = await sink(catalog).processBatch(records);
  assert.equal(replay.safeOffsets.get(0), 3n);
  assert.equal(catalog.attempts, 1);

  const lagging = new Catalog().published.get('ledger');
  catalog.published.set('ledger', lagging);
  catalog.beforeCommit = () => { throw { code: 'COMMIT_STATE_UNKNOWN' }; };
  await assert.rejects(sink(catalog).processBatch(records), failure('COMMIT_STATE_UNKNOWN'));
  assert.equal(lagging.rows.length, 0);
  assert.equal(catalog.attempts, 2);
});

test('an unavailable verification read preserves the original unknown outcome', async () => {
  const catalog = new Catalog();
  let poisonCalls = 0;
  const writer = sink(catalog, { onPoisonBatch() { poisonCalls++; return 'skip'; } });
  catalog.afterCommit = () => {
    catalog.readError = { code: 'ECONNRESET' };
    throw { code: 'COMMIT_STATE_UNKNOWN' };
  };
  await assert.rejects(writer.processBatch(records), failure('COMMIT_STATE_UNKNOWN'));
  assert.equal(poisonCalls, 0);
  assert.equal(catalog.attempts, 1);
});

test('a shared deadline bounds custom checkpoint reads even when they ignore cancellation', async () => {
  const catalog = new Catalog();
  for (const verificationTimeoutMs of [0, -1, 0.1, Infinity, 2 ** 31]) {
    assert.throws(() => sink(catalog, { verificationTimeoutMs }), { code: 'INVALID_ARGUMENT' });
  }
  const signals = [];
  catalog.afterCommit = () => {
    catalog.loadTableMetadata = async (_, { signal }) => {
      signals.push(signal);
      return new Promise(() => {});
    };
    throw { code: 'COMMIT_STATE_UNKNOWN' };
  };
  await assert.rejects(sink(catalog, { verificationTimeoutMs: 20 }).processBatch(records), failure('COMMIT_STATE_UNKNOWN'));
  assert.equal(signals.length, 2);
  assert.equal(signals[0], signals[1]);
  assert.equal(signals[0].aborted, true);
  assert.equal(catalog.attempts, 1);
});

test('mapping quarantine is shared and a missing empty snapshot aborts all drafts', async () => {
  const catalog = new Catalog();
  const writer = sink(catalog, { onPoisonBatch({ records }) {
    assert.deepEqual(records.map(({ offset }) => offset), [1n]);
    return 'skip';
  } }, [tables[0], {
    ...tables[1],
    mapRecord(record) {
      if (record.offset === 1n) throw new Error('invalid');
      return undefined;
    },
  }]);
  catalog.ignoreEmpty = true;
  await assert.rejects(writer.processBatch(records), failure('INVALID_CHECKPOINT'));
  for (const table of catalog.published.values()) assert.equal(table.rows.length, 0);
  catalog.ignoreEmpty = false;
  const result = await writer.processBatch(records);
  assert.equal(result.safeOffsets.get(0), 3n);
  assert.deepEqual(catalog.published.get('orders').rows, [{ id: 0n }, { id: 2n }]);
  assert.deepEqual(catalog.published.get('ledger').rows, []);
});

test('a fully cached replay checks every Iceberg table before reporting safe offsets', async () => {
  const catalog = new Catalog();
  const writer = sink(catalog);
  await writer.processBatch(records);
  const checkpoints = await writer.checkpoints();
  const ledger = catalog.published.get('ledger');
  ledger.metadata['table-uuid'] = 'replacement';
  await assert.rejects(writer.processBatch(records, { checkpoints }), (error) => {
    assert.ok(error instanceof SinkFanoutError);
    assert.equal(error.statuses.get('ledger').error.code, 'TABLE_REPLACED');
    assert.equal(error.statuses.get('orders').state, 'pending');
    return true;
  });
  assert.equal(catalog.attempts, 1);
});

test('rolling back a covered partition during mapping aborts the other partition too', async () => {
  const catalog = new Catalog();
  const initial = sink(catalog);
  await initial.processBatch(records.slice(0, 1));
  const backup = structuredClone(catalog.published.get('ledger'));
  await initial.processBatch(records.slice(1));
  const checkpoints = await initial.checkpoints();

  const writer = sink(catalog, {}, [tables[0], {
    ...tables[1],
    mapRecord(record) {
      assert.equal(record.partition, 1);
      catalog.published.set('ledger', backup);
      return tables[1].mapRecord(record);
    },
  }]);
  // The backup still covers the replayed offset, but lost the two later rows.
  const mixed = [records[0], { ...records[0], partition: 1 }];
  await assert.rejects(writer.processBatch(mixed, { checkpoints }), failure('OFFSET_REGRESSION'));
  assert.equal(catalog.published.get('orders').rows.length, 3);
  assert.equal(catalog.published.get('ledger').rows.length, 1);
});

for (const uncertain of [false, true]) {
  test('atomic progress survives a rollback after ' + (uncertain ? 'verification' : 'commit'), async () => {
    const catalog = new Catalog();
    const writer = sink(catalog);
    await writer.processBatch(records.slice(0, 1));
    const backup = catalog.published.get('ledger');
    if (uncertain) catalog.afterCommit = () => { throw { code: 'COMMIT_STATE_UNKNOWN' }; };
    const result = await writer.processBatch(records.slice(1, 2));
    result.statuses.get('ledger').checkpoint.nextOffsets.clear();
    catalog.published.set('ledger', backup);
    await assert.rejects(writer.processBatch(records.slice(2)), (error) => {
      assert.equal(error.statuses.get('ledger').error.code, 'OFFSET_REGRESSION');
      assert.equal(error.statuses.get('orders').state, 'pending');
      return true;
    });
    assert.equal(catalog.attempts, 2);
    assert.deepEqual(catalog.published.get('orders').rows, [{ id: 0n }, { id: 1n }]);
    assert.deepEqual(catalog.published.get('ledger').rows, [{ id: 0n }]);
    catalog.afterCommit = undefined;
    await sink(catalog).processBatch(records);
    for (const table of catalog.published.values()) assert.deepEqual(table.rows.map(r => r.id), [0n, 1n, 2n]);
  });
}

test('a cached writer fence survives a restore with identical offsets', async () => {
  const catalog = new Catalog();
  const original = sink(catalog);
  await original.processBatch(records);
  const backup = catalog.published;
  catalog.published = new Catalog().published;
  const newer = sink(catalog, { writerEpoch: 10n });
  await newer.processBatch(records);
  const checkpoints = await newer.checkpoints();
  catalog.published = backup;
  await assert.rejects(original.processBatch(records, { checkpoints }), failure('WRITER_FENCED'));
  assert.equal(catalog.attempts, 2);
});

test('a rollback between mapping and staging cannot skip unmapped records', async () => {
  const catalog = new Catalog();
  const writer = sink(catalog);
  await writer.processBatch(records.slice(0, 1));
  const checkpoints = await writer.checkpoints();
  catalog.published.set('ledger', new Catalog().published.get('ledger'));
  await assert.rejects(writer.processBatch(records, { checkpoints }), failure('OFFSET_REGRESSION'));
  assert.equal(catalog.published.get('orders').rows.length, 1);
  assert.equal(catalog.published.get('ledger').rows.length, 0);
});

test('Kafka offsets wait for the shared commit, with no independent fallback', async () => {
  const catalog = new Catalog();
  const topic = new DeterministicTopic('orders', 'v1', 1);
  const consumer = new FakeKafkaJsConsumer(topic, topic.produce(10));
  catalog.beforeCommit = () => { throw { code: 'UNSUPPORTED_FEATURE' }; };
  let poisonCalls = 0;
  const writer = sink(catalog, { onPoisonBatch() { poisonCalls++; return 'skip'; } });
  await assert.rejects(runKafkaJsSink(consumer, writer, { maxBatchWaitMs: 0 }),
    failure('UNSUPPORTED_FEATURE'));
  assert.equal(poisonCalls, 0);
  assert.equal(catalog.attempts, 1);
  assert.deepEqual(consumer.commitCalls, []);
  for (const table of catalog.published.values()) assert.equal(table.rows.length, 0);
  const restarted = new FakeKafkaJsConsumer(topic, topic.records);
  catalog.beforeCommit = () => assert.deepEqual(restarted.commitCalls, []);
  await runKafkaJsSink(restarted, sink(catalog), { maxBatchWaitMs: 0 });
  assert.deepEqual(restarted.groupOffsets, [10n]);
  for (const table of catalog.published.values()) assert.equal(table.rows.length, 10);
});

test('switching local tables from independent writes resumes each at its own offset', async () => {
  const state = new Catalog();
  const local = {
    loadTable: (id) => state.loadTableMetadata(id),
    async transaction(ids, work) {
      const drafts = structuredClone(state.published);
      const staged = ({ name }) => {
        const table = drafts.get(name);
        return {
          metadata: table.metadata,
          async append(rows, { snapshotSummary }) {
            table.rows.push(...rows);
            const id = BigInt(table.metadata.snapshots.length + 1);
            table.metadata = {
              ...table.metadata, 'current-snapshot-id': id,
              snapshots: [...table.metadata.snapshots, {
                'snapshot-id': id, 'parent-snapshot-id': table.metadata['current-snapshot-id'],
                summary: snapshotSummary,
              }],
            };
            return staged({ name });
          },
          async updateProperties(updates) {
            assert.equal(this.metadata, table.metadata);
            Object.assign(table.metadata.properties, updates);
            return staged({ name });
          },
        };
      };
      await work({ table: staged });
      state.published = drafts;
    },
  };
  const existing = new IcebergSinkAdapter(local, tables[0].identifier, source);
  await existing.writeBatch(records.slice(0, 2), [{ id: 0n }, { id: 1n }]);
  const writer = sink(local);
  const checkpoints = await writer.checkpoints();
  assert.equal(checkpoints.get('orders').nextOffsets.get(0), 2n);
  assert.equal(checkpoints.get('ledger').initialized, false);
  const result = await writer.processBatch(records, { checkpoints });
  assert.equal(result.statuses.get('orders').insertedRows, 1);
  assert.equal(result.statuses.get('ledger').insertedRows, 3);
  for (const table of state.published.values()) {
    assert.deepEqual(table.rows.map(({ id }) => id), [0n, 1n, 2n]);
  }
});

test('a partial cherry-pick cannot advance the group across an unresolved gap', async () => {
  const catalog = new Catalog();
  const writer = sink(catalog);
  const { metadata } = catalog.published.get('ledger');
  metadata['current-snapshot-id'] = 1n;
  metadata.snapshots.push({
    'snapshot-id': 1n,
    summary: { 'kafka.lakehouse-ts.v1.orders': JSON.stringify({
      topicIdentity: 'v1', commitId: 'partial', writerEpoch: '0',
      nextOffsets: { 0: '0' }, pendingOffsets: [[0, '2', '3']],
    }) },
  });
  const checkpoints = await writer.checkpoints();
  await assert.rejects(writer.processBatch([records[2]], { checkpoints }), { code: 'OFFSET_GAP' });
  await assert.rejects(writer.processBatch([records[2]], {
    checkpoints, readFrom: new Map([[0, 0n]]),
  }), failure('INVALID_CHECKPOINT'));
  assert.deepEqual(catalog.published.get('orders').rows, []);
  catalog.published.set('ledger', new Catalog().published.get('ledger'));
  await assert.rejects(writer.processBatch(records, { checkpoints }), failure('OFFSET_REGRESSION'));
  assert.deepEqual(catalog.published.get('orders').rows, []);
});

test('invalid bootstrap offsets cannot initialize any table or advance the group', async () => {
  const topic = new DeterministicTopic('orders', 'v1', 1);
  const batch = topic.produce(1);
  const catalog = new Catalog();
  const first = { partition: 0, offset: 0n };
  const invalid = [
    { destinationRetry: { shouldRetry: true } },
    ...['P' + '1'.repeat(129) + 'D', 'PT-1H', 'P9999999D'].map((duration) => ({
      initialOffset: 'by_duration:' + duration,
    })),
    ...[null, [null], [{ ...first, partition: '0' }], [first, first], [{ ...first, offset: -1n }]]
      .map((offsets) => ({ fetchOffsetsAtTimestamp: async () => offsets })),
  ];
  for (const options of invalid) {
    const consumer = new FakeKafkaJsConsumer(topic, batch);
    await assert.rejects(runKafkaJsSink(consumer, sink(catalog), {
      maxBatchWaitMs: 0, initialOffset: 'by_duration:P1DT2H0.0015S',
      fetchOffsetsAtTimestamp: async () => [first], ...options,
    }), { code: 'INVALID_ARGUMENT' });
    assert.deepEqual(consumer.commitCalls, []);
  }
  assert.equal(catalog.attempts, 0);
});

test('temporary catalog failures retry the whole batch and publish one group offset', async () => {
  const topic = new DeterministicTopic('orders', 'v1', 1);
  const consumer = new FakeKafkaJsConsumer(topic, topic.produce(4));
  const catalog = new Catalog();
  const errors = [{ name: 'TimeoutError' }, { code: 14 }, { code: 503 }, { code: 4 }, { code: 8 }];
  catalog.beforeCommit = (attempt) => {
    if (attempt <= errors.length) throw errors[attempt - 1];
  };
  const retries = [];
  const warnings = [];
  const reportError = new Error('reporting unavailable');
  await runKafkaJsSink(consumer, sink(catalog), {
    maxBatchWaitMs: 0,
    destinationRetry: { maxRetries: errors.length, initialBackoffMs: 1, maxBackoffMs: 2 },
    onRetry({ retry, delayMs }) {
      retries.push([retry, delayMs, consumer.commitCalls.length]);
      if (retry === 1) throw reportError;
    },
    onError(error) { warnings.push(error); },
  });
  assert.deepEqual(retries, [[1, 1, 0], [2, 2, 0], [3, 2, 0], [4, 2, 0], [5, 2, 0]]);
  assert.ok(warnings.includes(reportError));
  assert.deepEqual(consumer.groupOffsets, [4n]);
  assert.equal(consumer.commitCalls.length, 1);
  for (const table of catalog.published.values()) assert.equal(table.rows.length, 4);
});

test('loss of a pending heartbeat prevents the transaction from starting', async (t) => {
  const catalog = new Catalog();
  const writer = sink(catalog);
  const resolved = await writer.resolveSource();
  let tick;
  t.mock.method(globalThis, 'setInterval', (callback) => { tick = callback; return {}; });
  const buffer = createBatchBuffer({
    sink: writer, source: () => resolved, maxWaitMs: 60000, maxRecords: 100,
    destinationRetry: resolveDestinationRetry(), checkpoints: await writer.checkpoints(),
    commitOffsets: async () => assert.fail('unexpected offset commit'),
  });
  const heartbeatError = new Error('group membership lost');
  const heartbeat = t.mock.fn(async () => { throw heartbeatError; });
  const enqueue = (stale) => buffer.enqueue({
    records, payload: { isRunning: () => true, isStale: () => stale, heartbeat },
  });
  const stale = enqueue(true);
  const current = assert.rejects(enqueue(false), heartbeatError);
  tick();
  tick();
  await Promise.all([buffer.flush(), stale, current]);
  assert.equal(heartbeat.mock.callCount(), 1);
  assert.equal(catalog.attempts, 0);
});

test('a recreated topic needs every table to approve the reset inside the transaction', async () => {
  const catalog = new Catalog();
  const replacement = { ...source, topicIdentity: 'v2' };
  const targets = tables.map((table) => ({ ...table, acceptTopicReset: () => true }));
  const unapproved = KafkaLakehouseSink.atomicIceberg(replacement, catalog, [targets[0], tables[1]]);
  const freshStart = { checkpoints: await unapproved.checkpoints() };
  // A concurrent writer can publish the old topic after the initial read.
  await sink(catalog).processBatch(records);
  await assert.rejects(unapproved.processBatch(records, freshStart), failure('TOPIC_RECREATED'));
  assert.equal(catalog.attempts, 2);
  for (const table of catalog.published.values()) assert.equal(table.rows.length, 3);
  const approved = KafkaLakehouseSink.atomicIceberg(replacement, catalog, targets);
  const result = await approved.processBatch(records.slice(0, 1), freshStart);
  for (const status of result.statuses.values()) {
    assert.equal(status.checkpoint.topicIdentity, 'v2');
    assert.equal(status.checkpoint.nextOffsets.get(0), 1n);
  }
});

test('cached offsets from an earlier topic cannot confirm the first batch of its replacement', async () => {
  const catalog = new Catalog();
  const original = sink(catalog);
  await original.processBatch(records);
  const checkpoints = await original.checkpoints();
  const replacement = { ...source, topicIdentity: 'v2' };
  const first = [{ ...records[0], value: 42n }];
  const blocked = KafkaLakehouseSink.atomicIceberg(replacement, catalog, tables);
  await assert.rejects(blocked.processBatch(first, { checkpoints }), failure('TOPIC_RECREATED'));
  for (const status of blocked.statuses.values()) assert.equal(status.checkpoint, undefined);
  assert.equal(catalog.attempts, 1);

  const approvals = [];
  const targets = tables.map((table) => ({
    ...table,
    mapRecord: (record) => ({ id: record.value }),
    acceptTopicReset(previous, next) { approvals.push([table.name, previous, next]); return true; },
  }));
  const writer = KafkaLakehouseSink.atomicIceberg(replacement, catalog, targets);
  const result = await writer.processBatch(first, { checkpoints });
  assert.deepEqual(approvals.sort(), [['ledger', 'v1', 'v2'], ['orders', 'v1', 'v2']]);
  assert.equal(result.safeOffsets.get(0), 1n);
  assert.equal(checkpoints.get('orders').nextOffsets.get(0), 3n);
  for (const table of catalog.published.values()) assert.deepEqual(table.rows.map(r => r.id), [0n, 1n, 2n, 42n]);
  const replay = await writer.processBatch(first, { checkpoints });
  assert.equal(replay.safeOffsets.get(0), 1n);
  assert.equal(catalog.attempts, 2);
});

test('atomic Iceberg shares one decode per record across projections and conflict restaging', async () => {
  const catalog = new Catalog();
  catalog.beforeCommit = (attempt) => {
    if (attempt === 1) throw { icebergCode: 'COMMIT_CONFLICT' };
  };
  const calls = [];
  const map = schemaRegistryMapper({
    async decode(bytes) {
      calls.push(bytes[0]);
      return { schemaType: 'AVRO', schemaId: 5, value: { id: BigInt(bytes[0]) } };
    },
  });
  const writer = sink(catalog, {}, tables.map((table) => ({
    ...table, mapRecord: map(({ value }) => ({ id: value.id, destination: table.name })),
  })));
  const batch = records.map((row) => ({ ...row, value: row.offset === 2n ? null : Buffer.of(Number(row.offset)) }));
  const result = await writer.processBatch(batch);
  assert.deepEqual(calls, [0, 1]);
  assert.equal(catalog.attempts, 2);
  assert.equal(result.safeOffsets.get(0), 3n);
  for (const [destination, table] of catalog.published) {
    assert.deepEqual(table.rows, [{ id: 0n, destination }, { id: 1n, destination }]);
  }
});
