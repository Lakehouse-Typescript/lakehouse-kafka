import assert from 'node:assert/strict';
import test from 'node:test';
import {
  DeltaSinkAdapter,
  IcebergSinkAdapter,
  KafkaLakehouseError,
  KafkaLakehouseSink,
  SinkFanoutError,
  runKafkaJsSink,
} from '../dist/index.js';
import {
  deltaAppId,
  deltaSourcePrefix,
  parseDeltaAppId,
  icebergTableCheckpointKey,
  legacyIcebergCheckpointKey,
  readIcebergCheckpoint,
  resolveSource,
} from '../dist/checkpoint.js';
import { deduplicateRecordsWithRows } from '../dist/batch.js';
import { SKIPPED_ROW } from '../dist/skipped-row.js';
import { DeterministicTopic, FakeKafkaJsConsumer } from './support/fake-kafka.mjs';

const sourceInput = {
  topic: 'orders',
  groupId: 'orders-sink-v1',
  topicIdentity: 'topic-incarnation-1',
};

function runFastKafkaJsSink(consumer, sink, options = {}) {
  return runKafkaJsSink(consumer, sink, { maxBatchWaitMs: 0, ...options });
}

function record(partition, offset, value = `value-${partition}-${offset}`) {
  return {
    topic: 'orders',
    partition,
    offset: String(offset),
    key: Buffer.from(`${partition}-${offset}`),
    value: Buffer.from(value),
    timestamp: '1700000000000',
  };
}

function checkpointPayload({ topicIdentity = 'topic-incarnation-1', offsets = { 0: '2' }, epoch = '3', commitId = 'commit-a' } = {}) {
  return JSON.stringify({ topicIdentity, nextOffsets: offsets, writerEpoch: epoch, commitId });
}

class FakeDeltaTable {
  constructor(state = { version: 0n, transactions: new Map(), rows: [] }) {
    this.state = state;
    this.version = state.version;
    this.metadata = state.metadata;
  }

  async latest() {
    return new FakeDeltaTable(this.state);
  }

  transactionVersions(prefix) {
    return new Map([...this.state.transactions]
      .filter(([appId]) => appId.startsWith(prefix)));
  }

  files() {
    return this.state.rows.length ? [{}] : [];
  }

  async append(rows, options) {
    const { appId, version } = options.transaction;
    const known = this.state.transactions.get(appId);
    if (known !== undefined && known >= version) {
      return this.latest();
    }
    this.state.version += 1n;
    this.state.transactions.set(appId, version);
    this.state.rows.push(...rows);
    return this.latest();
  }
}

class MemorySink {
  constructor(name, events, options = {}) {
    this.name = name;
    this.events = events;
    this.offsets = new Map();
    this.epoch = 0n;
    this.rows = [];
    this.initialized = false;
    this.fail = options.fail ?? false;
    this.rowField = options.rowField;
  }

  async checkpoint() {
    return {
      sink: this.name,
      topicIdentity: 'topic-incarnation-1',
      nextOffsets: new Map(this.offsets),
      writerEpoch: this.epoch,
      initialized: this.initialized,
    };
  }

  async writeBatch(records, rows, epoch) {
    this.events.push(this.name);
    if (this.fail) {
      throw new Error(`${this.name} write failed`);
    }
    if (this.epoch > epoch) {
      throw new KafkaLakehouseError('WRITER_FENCED', `${this.name} writer fenced`);
    }
    this.rows.push(...rows.filter((row) => row !== SKIPPED_ROW));
    for (const value of records) {
      const next = BigInt(value.offset) + 1n;
      if (next > (this.offsets.get(value.partition) ?? 0n)) {
        this.offsets.set(value.partition, next);
      }
    }
    this.epoch = epoch;
    this.initialized = true;
    return {
      checkpoint: await this.checkpoint(),
      insertedRows: rows.filter((row) => row !== SKIPPED_ROW).length,
      commitId: `${this.name}-${this.rows.length}`,
    };
  }
}

test('checkpoint parsing follows ancestry and fails closed on corruption or expiry', async (t) => {
  const source = await resolveSource(sourceInput);
  const key = `kafka.lakehouse-ts.v1.${encodeURIComponent(source.sourceId)}`;
  const state = checkpointPayload();
  const metadata = {
    'current-snapshot-id': 12n,
    snapshots: [
      { 'snapshot-id': 10n, 'parent-snapshot-id': null, summary: { [key]: state } },
      { 'snapshot-id': 11n, 'parent-snapshot-id': 10n, summary: { operation: 'replace' } },
      { 'snapshot-id': 12n, 'parent-snapshot-id': 11n, summary: { operation: 'append' } },
    ],
  };
  assert.equal(readIcebergCheckpoint(metadata, 'main', key).commitId, 'commit-a');

  await t.test('rejects malformed summary JSON', () => {
    const broken = structuredClone(metadata);
    broken.snapshots[2].summary[key] = '{';
    assert.throws(() => readIcebergCheckpoint(broken, 'main', key),
      (error) => error.code === 'INVALID_CHECKPOINT');
  });

  await t.test('rejects malformed checkpoint values', () => {
    const broken = structuredClone(metadata);
    broken.snapshots[2].summary[key] = JSON.stringify({
      topicIdentity: 'topic-incarnation-1',
      nextOffsets: { 0: 'not-an-offset' },
      writerEpoch: '3',
      commitId: 'commit-b',
    });
    assert.throws(() => readIcebergCheckpoint(broken, 'main', key),
      (error) => error.code === 'INVALID_CHECKPOINT');
  });

  await t.test('rejects an expired parent before replaying from zero', () => {
    const expired = {
      'current-snapshot-id': 12n,
      snapshots: [{
        'snapshot-id': 12n,
        'parent-snapshot-id': 11n,
        summary: { operation: 'replace' },
      }],
    };
    assert.throws(() => readIcebergCheckpoint(expired, 'main', key),
      (error) => error.code === 'CHECKPOINT_EXPIRED');
  });
});

test('Iceberg sink resumes when retention keeps the last two checkpoints',
  async () => {
    const identifier = { namespace: ['stream'], name: 'orders' };
    const source = await resolveSource(sourceInput);
    let metadata = { 'current-snapshot-id': -1n, snapshots: [], properties: {} };
    let nextSnapshotId = 1n;
    const catalog = {
      async loadTableMetadata() {
        return { metadata };
      },
      async transaction(_identifier, work) {
        const table = { metadata };
        await work({
          table,
          updateProperties(updates) {
            metadata = {
              ...metadata,
              properties: { ...metadata.properties, ...updates },
            };
          },
          async append(_rows, options) {
            const id = nextSnapshotId++;
            const parent = table.metadata['current-snapshot-id'];
            metadata = {
              ...table.metadata,
              'current-snapshot-id': id,
              snapshots: [
                ...table.metadata.snapshots,
                {
                  'snapshot-id': id,
                  ...(parent !== -1n && { 'parent-snapshot-id': parent }),
                  summary: { ...options.snapshotSummary },
                },
              ],
            };
          },
        });
      },
    };
    const sink = new IcebergSinkAdapter(catalog, identifier, sourceInput);

    await sink.writeBatch([record(0, 0)], [{ id: 0 }]);
    metadata.snapshots[0].summary[legacyIcebergCheckpointKey(source)] =
      JSON.stringify({
        topicIdentity: source.topicIdentity,
        nextOffsets: { 0: '1' },
        writerEpoch: '0',
        commitId: 'legacy-checkpoint',
      });
    for (let offset = 1; offset < 5; offset += 1) {
      await sink.writeBatch([record(0, offset)], [{ id: offset }]);
    }

    metadata = {
      ...metadata,
      snapshots: metadata.snapshots.slice(-2),
    };
    const result = await sink.writeBatch([record(0, 5)], [{ id: 5 }]);

    assert.equal(result.insertedRows, 1);
    assert.equal(result.checkpoint.nextOffsets.get(0), 6n);
    assert.equal(metadata.snapshots.length, 3);
  });

test('Iceberg metadata checkpoints survive snapshot expiry and allow explicit initialization', async () => {
  const identifier = { namespace: ['stream'], name: 'orders' };
  const source = await resolveSource(sourceInput);
  const propertyKey = icebergTableCheckpointKey(source, 'main');
  let metadata = {
    'current-snapshot-id': 12n,
    snapshots: [{
      'snapshot-id': 12n,
      'parent-snapshot-id': 11n,
      summary: { operation: 'rewrite' },
    }],
    properties: {},
  };
  let nextSnapshotId = 13n;
  const catalog = {
    async loadTableMetadata() {
      return { metadata };
    },
    async transaction(_identifier, work) {
      let staged = structuredClone(metadata);
      const transaction = {
        get table() {
          return { metadata: staged };
        },
        updateProperties(updates) {
          staged = {
            ...staged,
            properties: { ...staged.properties, ...updates },
          };
        },
        async append(_rows, options) {
          const id = nextSnapshotId++;
          const parent = staged['current-snapshot-id'];
          staged = {
            ...staged,
            'current-snapshot-id': id,
            snapshots: [...staged.snapshots, {
              'snapshot-id': id,
              'parent-snapshot-id': parent,
              summary: { ...options.snapshotSummary },
            }],
          };
        },
      };
      await work(transaction);
      metadata = staged;
    },
  };
  const sink = new IcebergSinkAdapter(catalog, identifier, sourceInput, {
    initialization: 'allow-existing',
  });

  const initialized = await sink.checkpoint();
  assert.equal(initialized.initialized, false);
  assert.equal(initialized.nextOffsets.size, 0);

  const committed = await sink.writeBatch([record(0, 50)], [{ id: 50 }], 4n);
  assert.equal(committed.checkpoint.nextOffsets.get(0), 51n);
  assert.ok(metadata.properties[propertyKey]);

  metadata = {
    ...metadata,
    'current-snapshot-id': 14n,
    snapshots: [{
      'snapshot-id': 14n,
      'parent-snapshot-id': 13n,
      summary: { operation: 'rewrite' },
    }],
  };
  const recovered = await sink.checkpoint();
  assert.equal(recovered.nextOffsets.get(0), 51n);
  assert.equal(recovered.writerEpoch, 4n);
});

test('Iceberg resolves an expired fast-forwarded branch from its matching table checkpoint', async () => {
  const identifier = { namespace: ['stream'], name: 'orders' };
  const source = await resolveSource(sourceInput);
  const mainProperty = icebergTableCheckpointKey(source, 'main');
  const branchProperty = icebergTableCheckpointKey(source, 'ingest');
  const checkpoint = (nextOffset) => JSON.stringify({
    topicIdentity: source.topicIdentity,
    nextOffsets: { 0: String(nextOffset) },
    writerEpoch: '7',
    commitId: `commit-${nextOffset}`,
  });
  const metadata = {
    'current-snapshot-id': 12n,
    refs: {
      main: { 'snapshot-id': 12n },
      ingest: { 'snapshot-id': 12n },
    },
    snapshots: [{
      'snapshot-id': 12n,
      'parent-snapshot-id': 11n,
      summary: { operation: 'rewrite' },
    }],
    properties: {
      [mainProperty]: checkpoint(40),
      [branchProperty]: checkpoint(44),
    },
  };
  const sink = new IcebergSinkAdapter({
    async loadTableMetadata() {
      return { metadata };
    },
  }, identifier, sourceInput);

  assert.equal((await sink.checkpoint()).nextOffsets.get(0), 44n);
});

test('exact duplicate offsets are collapsed and conflicting payloads fail', () => {
  const first = record(0, 1);
  const duplicate = { ...first, offset: 1n };
  const batch = deduplicateRecordsWithRows(
    [first, duplicate],
    [{ value: 1 }, { value: 1 }],
  );
  assert.equal(batch.records.length, 1);
  const headered = {
    ...record(0, 2),
    headers: { trace: [Buffer.from('trace-a'), 'trace-b'] },
  };
  const headerReplay = {
    ...headered,
    headers: { trace: [Buffer.from('trace-a'), 'trace-b'] },
  };
  assert.equal(deduplicateRecordsWithRows(
    [headered, headerReplay],
    [{ value: 2 }, { value: 2 }],
  ).records.length, 1);
  assert.throws(
    () => deduplicateRecordsWithRows(
      [first, { ...first, value: Buffer.from('different') }],
      [{ value: 1 }, { value: 2 }],
    ),
    (error) => error.code === 'INVALID_ARGUMENT',
  );
  assert.throws(
    () => deduplicateRecordsWithRows([first], [null]),
    (error) => error.code === 'INVALID_ARGUMENT',
  );
});

test('Delta transaction markers recover offsets and dedupe replay', async () => {
  const table = new FakeDeltaTable();
  const adapter = new DeltaSinkAdapter(table, sourceInput);
  const first = [record(0, 0), record(0, 1)];
  const rows = first.map((entry) => ({ key: String(entry.offset) }));
  const committed = await adapter.writeBatch(first, rows, 2n);
  assert.equal(committed.checkpoint.nextOffsets.get(0), 2n);
  assert.equal(table.state.rows.length, 2);

  const replayed = await adapter.writeBatch(first, rows, 2n);
  assert.equal(replayed.insertedRows, 0);
  assert.equal(table.state.rows.length, 2);
  assert.equal(replayed.checkpoint.nextOffsets.get(0), 2n);
  const resolved = await resolveSource(sourceInput);
  const appId = deltaAppId(resolved, 2n, 0);
  assert.deepEqual(parseDeltaAppId(deltaSourcePrefix(resolved), appId), {
    topicIdentity: 'topic-incarnation-1',
    writerEpoch: 2n,
    partition: 0,
  });
});

test('Delta adapter reports transaction marker retention settings', async () => {
  const table = new FakeDeltaTable({
    version: 0n,
    transactions: new Map(),
    rows: [],
    metadata: {
      configuration: { 'delta.setTransactionRetentionDuration': 'interval 1 day' },
    },
  });
  const adapter = new DeltaSinkAdapter(table, sourceInput);

  await assert.rejects(adapter.checkpoint(),
    (error) => error.code === 'DELTA_TRANSACTION_RETENTION');
});

test('direct Iceberg and Delta writes reject records from another topic', async () => {
  const wrongTopicRecord = { ...record(0, 0), topic: 'refunds' };
  const table = new FakeDeltaTable();
  const delta = new DeltaSinkAdapter(table, sourceInput);
  await assert.rejects(
    delta.writeBatch([wrongTopicRecord], [{ id: 1 }], 1n),
    (error) => error.code === 'INVALID_ARGUMENT',
  );
  assert.equal(table.state.rows.length, 0);

  let transactionCalls = 0;
  const catalog = {
    async loadTableMetadata() {
      return { metadata: { snapshots: [] } };
    },
    async transaction(_identifier, work) {
      transactionCalls += 1;
      return work({
        table: { metadata: { snapshots: [] } },
        async append() {},
      });
    },
  };
  const iceberg = new IcebergSinkAdapter(
    catalog,
    { namespace: ['stream'], name: 'orders' },
    sourceInput,
  );
  await assert.rejects(
    iceberg.writeBatch([wrongTopicRecord], [{ id: 1 }], 1n),
    (error) => error.code === 'INVALID_ARGUMENT',
  );
  assert.equal(transactionCalls, 0);
});

test('Iceberg and Delta reject unsafe numeric writer epochs', async () => {
  const unsafeEpoch = Number.MAX_SAFE_INTEGER + 1;
  const table = new FakeDeltaTable();
  const delta = new DeltaSinkAdapter(table, sourceInput);
  await assert.rejects(
    delta.writeBatch([record(0, 0)], [{ id: 1 }], unsafeEpoch),
    (error) => error.code === 'INVALID_ARGUMENT',
  );
  assert.equal(table.state.rows.length, 0);

  let transactionCalls = 0;
  const catalog = {
    async transaction() {
      transactionCalls += 1;
    },
    async loadTableMetadata() {
      return { metadata: { snapshots: [] } };
    },
  };
  const iceberg = new IcebergSinkAdapter(
    catalog,
    { namespace: ['stream'], name: 'orders' },
    sourceInput,
  );
  await assert.rejects(
    iceberg.writeBatch([record(0, 0)], [{ id: 1 }], unsafeEpoch),
    (error) => error.code === 'INVALID_ARGUMENT',
  );
  assert.equal(transactionCalls, 0);
});

test('older Delta writer epochs are fenced after a successor writes', async () => {
  const table = new FakeDeltaTable();
  const adapter = new DeltaSinkAdapter(table, sourceInput);
  await adapter.writeBatch([record(0, 0)], [{ id: 0 }], 3n);
  await assert.rejects(
    adapter.writeBatch([record(0, 1)], [{ id: 1 }], 2n),
    (error) => error.code === 'WRITER_FENCED',
  );
});

test('topic recreation requires explicit reset approval', async () => {
  let identity = 'topic-incarnation-1';
  const source = { ...sourceInput, topicIdentity: () => identity };
  const table = new FakeDeltaTable();
  const original = new DeltaSinkAdapter(table, source);
  await original.writeBatch([record(0, 0)], [{ id: 1 }], 1n);
  identity = 'topic-incarnation-2';
  await assert.rejects(original.checkpoint(),
    (error) => error.code === 'TOPIC_RECREATED');

  const reset = new DeltaSinkAdapter(table, source, {
    acceptTopicReset: async (previous, current) =>
      previous === 'topic-incarnation-1' && current === 'topic-incarnation-2',
  });
  const checkpoint = await reset.checkpoint();
  assert.equal(checkpoint.topicIdentity, identity);
  assert.equal(checkpoint.nextOffsets.size, 0);
  await reset.writeBatch([record(0, 0)], [{ id: 2 }], 1n);
  assert.equal(table.state.rows.length, 2);
});

test('fan-out uses per-sink row mappings and reports lag on failure', async () => {
  const events = [];
  const iceberg = new MemorySink('iceberg', events);
  const delta = new MemorySink('delta', events, { fail: true });
  const coordinator = new KafkaLakehouseSink(sourceInput, [
    { adapter: iceberg, mapRecord: (entry) => ({ amount: entry.offset }) },
    { adapter: delta, mapRecord: (entry) => ({ cents: entry.offset }) },
  ], 4n);
  await assert.rejects(coordinator.processBatch([record(0, 0)]),
    (error) => error instanceof SinkFanoutError);
  assert.deepEqual(iceberg.rows, [{ amount: '0' }]);
  assert.equal(coordinator.statuses.get('iceberg').confirmed, true);
  assert.equal(coordinator.statuses.get('delta').confirmed, false);
  assert.equal(coordinator.statuses.get('delta').lagByPartition.get(0), 1n);
  assert.deepEqual(events, ['iceberg', 'delta']);
});

test('row mappers receive the resolved topic identity', async () => {
  const events = [];
  const sink = new MemorySink('iceberg', events);
  const coordinator = new KafkaLakehouseSink(sourceInput, [{
    adapter: sink,
    mapRecord: (entry, source) => ({
      identity: source.topicIdentity,
      offset: entry.offset,
    }),
  }], 2n);
  await coordinator.processBatch([record(0, 0)]);
  assert.deepEqual(sink.rows, [{ identity: 'topic-incarnation-1', offset: '0' }]);
});

test('KafkaLakehouseSink accepts named writer epoch options', async () => {
  const events = [];
  const sink = new MemorySink('iceberg', events);
  const coordinator = new KafkaLakehouseSink(sourceInput, [{
    adapter: sink,
    mapRecord: (entry) => ({ offset: entry.offset }),
  }], { writerEpoch: 3n });

  await coordinator.processBatch([record(0, 0)]);

  assert.equal(sink.epoch, 3n);
});

test('KafkaJS runner seeks to the lower durable checkpoint and commits after both sinks', async () => {
  const events = [];
  const topic = new DeterministicTopic('orders', 'topic-incarnation-1', 1);
  topic.produce(3);
  const iceberg = new MemorySink('iceberg', events);
  const delta = new MemorySink('delta', events);
  const coordinator = new KafkaLakehouseSink(sourceInput, [
    { adapter: iceberg, mapRecord: (entry) => ({ iceberg: entry.offset }) },
    { adapter: delta, mapRecord: (entry) => ({ delta: entry.offset }) },
  ], 1n);
  const consumer = new FakeKafkaJsConsumer(topic, topic.records, [2]);
  const baseCommit = consumer.commitOffsets.bind(consumer);
  consumer.commitOffsets = (offsets) => {
    events.push('kafka');
    return baseCommit(offsets);
  };
  await runFastKafkaJsSink(consumer, coordinator);
  assert.equal(consumer.seekCalls.length, 1);
  assert.equal(consumer.seekCalls[0].offset, '0');
  assert.equal(consumer.groupOffsets[0], 3n);
  assert.deepEqual(events, ['iceberg', 'delta', 'kafka']);
  assert.equal(consumer.disconnectCalls, 1);
  assert.equal(consumer.listeners.get('group_join').length, 0);
});

test('KafkaJS consumer cleanup runs after startup failure', async () => {
  const events = [];
  const topic = new DeterministicTopic('orders', 'topic-incarnation-1', 1);
  const iceberg = new MemorySink('iceberg', events);
  const coordinator = new KafkaLakehouseSink(sourceInput, [
    { adapter: iceberg, mapRecord: (entry) => ({ iceberg: entry.offset }) },
  ], 1n);
  const consumer = new FakeKafkaJsConsumer(topic, []);
  consumer.run = async () => {
    throw new Error('deterministic consumer startup failure');
  };
  await assert.rejects(runFastKafkaJsSink(consumer, coordinator), /consumer startup failure/u);
  assert.equal(consumer.disconnectCalls, 1);
  assert.equal(consumer.listeners.get('group_join').length, 0);
});

test('KafkaJS consumer requires a shutdown signal and stops on abort', async () => {
  const events = [];
  const topic = new DeterministicTopic('orders', 'topic-incarnation-1', 1);
  topic.produce(1);
  const iceberg = new MemorySink('iceberg', events);
  const coordinator = new KafkaLakehouseSink(sourceInput, [
    { adapter: iceberg, mapRecord: (entry) => ({ iceberg: entry.offset }) },
  ], 1n);
  const consumer = new FakeKafkaJsConsumer(topic, topic.records);
  let stopCalls = 0;
  consumer.stop = async () => { stopCalls += 1; };
  await assert.rejects(
    runFastKafkaJsSink(consumer, coordinator),
    (error) => error.code === 'INVALID_ARGUMENT',
  );
  assert.equal(consumer.connectCalls, 0);

  const controller = new AbortController();
  const run = runFastKafkaJsSink(consumer, coordinator, { signal: controller.signal });
  setImmediate(() => controller.abort());
  await run;
  assert.equal(stopCalls, 1);
  assert.equal(consumer.disconnectCalls, 1);
  assert.equal(consumer.listeners.get('group_join').length, 0);
});

test('KafkaJS fatal crashes exit while retriable crashes wait for shutdown', async () => {
  const events = [];
  const topic = new DeterministicTopic('orders', 'topic-incarnation-1', 1);
  topic.produce(1);
  const iceberg = new MemorySink('iceberg', events);
  const coordinator = new KafkaLakehouseSink(sourceInput, [
    { adapter: iceberg, mapRecord: (entry) => ({ iceberg: entry.offset }) },
  ], 1n);
  const fatalConsumer = new FakeKafkaJsConsumer(topic, topic.records);
  let fatalStopCalls = 0;
  fatalConsumer.stop = async () => { fatalStopCalls += 1; };
  const fatalController = new AbortController();
  const fatalError = new Error('non-retriable sink error');
  const fatalRun = runFastKafkaJsSink(fatalConsumer, coordinator, {
    signal: fatalController.signal,
  });
  setImmediate(() => {
    void fatalConsumer.emit('crash', {
      payload: { error: fatalError, restart: false },
    });
  });
  await assert.rejects(fatalRun, (error) => error === fatalError);
  assert.equal(fatalStopCalls, 1);
  assert.equal(fatalConsumer.disconnectCalls, 1);
  assert.equal(fatalConsumer.listeners.get('group_join').length, 0);
  assert.equal(fatalConsumer.listeners.get('crash').length, 0);

  const retryConsumer = new FakeKafkaJsConsumer(topic, topic.records);
  let retryStopCalls = 0;
  retryConsumer.stop = async () => { retryStopCalls += 1; };
  const retryController = new AbortController();
  const retryRun = runFastKafkaJsSink(retryConsumer, coordinator, {
    signal: retryController.signal,
  });
  setImmediate(async () => {
    await retryConsumer.emit('crash', {
      payload: { error: new Error('retriable connection error'), restart: true },
    });
    assert.equal(retryConsumer.disconnectCalls, 0);
    retryController.abort();
  });
  await retryRun;
  assert.equal(retryStopCalls, 1);
  assert.equal(retryConsumer.disconnectCalls, 1);
  assert.equal(retryConsumer.listeners.get('group_join').length, 0);
  assert.equal(retryConsumer.listeners.get('crash').length, 0);
});

test('KafkaJS runner preserves primary errors and attempts every cleanup step', async () => {
  const events = [];
  const topic = new DeterministicTopic('orders', 'topic-incarnation-1', 1);
  const iceberg = new MemorySink('iceberg', events);
  const coordinator = new KafkaLakehouseSink(sourceInput, [
    { adapter: iceberg, mapRecord: (entry) => ({ iceberg: entry.offset }) },
  ], 1n);
  const connectFailure = new Error('consumer connection failure');
  const consumer = new FakeKafkaJsConsumer(topic, []);
  consumer.connect = async () => { throw connectFailure; };
  consumer.disconnect = async () => {
    consumer.disconnectCalls += 1;
    throw new Error('disconnect cleanup failure');
  };
  await assert.rejects(
    runFastKafkaJsSink(consumer, coordinator),
    (error) => error === connectFailure,
  );
  assert.equal(consumer.disconnectCalls, 1);

  const stopConsumer = new FakeKafkaJsConsumer(topic, []);
  const stopFailure = new Error('stop cleanup failure');
  stopConsumer.stop = async () => { throw stopFailure; };
  let disconnectCalls = 0;
  stopConsumer.disconnect = async () => { disconnectCalls += 1; };
  const controller = new AbortController();
  const run = runFastKafkaJsSink(stopConsumer, coordinator, { signal: controller.signal });
  setImmediate(() => controller.abort());
  await assert.rejects(run, (error) => error === stopFailure);
  assert.equal(disconnectCalls, 1);
  assert.equal(stopConsumer.listeners.get('group_join').length, 0);
  assert.equal(stopConsumer.listeners.get('crash').length, 0);
});

test('KafkaJS runner leaves the group offset untouched when seek does not apply', async () => {
  const events = [];
  const topic = new DeterministicTopic('orders', 'topic-incarnation-1', 1);
  topic.produce(3);
  const iceberg = new MemorySink('iceberg', events);
  iceberg.offsets.set(0, 1n);
  iceberg.epoch = 1n;
  const coordinator = new KafkaLakehouseSink(sourceInput, [
    { adapter: iceberg, mapRecord: (entry) => ({ iceberg: entry.offset }) },
  ], 1n);
  const consumer = new FakeKafkaJsConsumer(topic, topic.records, [2], { ignoreSeek: true });
  let errorCalls = 0;
  await assert.rejects(runFastKafkaJsSink(consumer, coordinator, {
    onError: () => { errorCalls += 1; },
  }),
    (error) => error.code === 'BROKER_OFFSET_AHEAD');
  assert.equal(consumer.groupOffsets[0], 2n);
  assert.equal(consumer.commitCalls.length, 0);
  assert.deepEqual(events, []);
  assert.equal(consumer.disconnectCalls, 1);
  assert.equal(consumer.listeners.get('group_join').length, 0);
  assert.equal(errorCalls, 1);
});

test('KafkaJS runner does not commit group offsets when a lakehouse sink fails', async () => {
  const events = [];
  const topic = new DeterministicTopic('orders', 'topic-incarnation-1', 1);
  topic.produce(2);
  const iceberg = new MemorySink('iceberg', events);
  const delta = new MemorySink('delta', events, { fail: true });
  const coordinator = new KafkaLakehouseSink(sourceInput, [
    { adapter: iceberg, mapRecord: (entry) => ({ iceberg: entry.offset }) },
    { adapter: delta, mapRecord: (entry) => ({ delta: entry.offset }) },
  ], 1n);
  const consumer = new FakeKafkaJsConsumer(topic, topic.records);
  let errorCalls = 0;
  let reportedError;
  await assert.rejects(runFastKafkaJsSink(consumer, coordinator, {
    onError: (error) => {
      errorCalls += 1;
      reportedError = error;
    },
  }),
    (error) => error instanceof SinkFanoutError);
  assert.deepEqual(consumer.groupOffsets, [0n]);
  assert.equal(consumer.commitCalls.length, 0);
  assert.equal(consumer.disconnectCalls, 1);
  assert.equal(consumer.listeners.get('group_join').length, 0);
  assert.equal(errorCalls, 1);
  assert.ok(reportedError instanceof SinkFanoutError);
});

test('KafkaJS runner skips a failed batch only after its dead-letter callback acknowledges it', async () => {
  const events = [];
  const topic = new DeterministicTopic('orders', 'topic-incarnation-1', 1);
  const produced = topic.produce(2);
  const iceberg = new MemorySink('iceberg', events);
  const deadLettered = [];
  let seenFailures;
  const coordinator = new KafkaLakehouseSink(sourceInput, [{
    adapter: iceberg,
    mapRecord: (entry) => {
      if (BigInt(entry.offset) === 1n) throw new Error('row does not match table schema');
      return { offset: entry.offset };
    },
  }], {
    writerEpoch: 1n,
    onPoisonBatch: ({ records, failures }) => {
      deadLettered.push(...records);
      seenFailures = failures;
      return 'skip';
    },
  });
  const consumer = new FakeKafkaJsConsumer(topic, produced);

  await runFastKafkaJsSink(consumer, coordinator);

  assert.deepEqual(deadLettered.map(({ offset }) => String(offset)), ['0', '1']);
  assert.equal(seenFailures.length, 1);
  assert.equal(String(seenFailures[0].record.offset), '1');
  assert.deepEqual(iceberg.rows, []);
  assert.equal(iceberg.offsets.get(0), 2n);
  assert.equal(consumer.groupOffsets[0], 2n);
});

test('KafkaJS runner can dead-letter a sink write failure before advancing group offsets', async () => {
  const events = [];
  const topic = new DeterministicTopic('orders', 'topic-incarnation-1', 1);
  const produced = topic.produce(2);
  const iceberg = new MemorySink('iceberg', events);
  const delta = new MemorySink('delta', events);
  const writeDeltaBatch = delta.writeBatch.bind(delta);
  let failOnce = true;
  delta.writeBatch = async (...args) => {
    if (failOnce) {
      failOnce = false;
      throw new Error('row does not match the Delta schema');
    }
    return writeDeltaBatch(...args);
  };
  const deadLettered = [];
  const coordinator = new KafkaLakehouseSink(sourceInput, [
    { adapter: iceberg, mapRecord: (entry) => ({ iceberg: entry.offset }) },
    { adapter: delta, mapRecord: (entry) => ({ delta: entry.offset }) },
  ], {
    writerEpoch: 1n,
    onPoisonBatch: ({ records, failures }) => {
      assert.equal(failures[0].sink, 'delta');
      deadLettered.push(...records);
      return 'skip';
    },
  });
  const consumer = new FakeKafkaJsConsumer(topic, produced);

  await runFastKafkaJsSink(consumer, coordinator);

  assert.equal(deadLettered.length, 2);
  assert.equal(iceberg.rows.length, 2);
  assert.deepEqual(delta.rows, []);
  assert.equal(iceberg.offsets.get(0), 2n);
  assert.equal(delta.offsets.get(0), 2n);
  assert.equal(consumer.groupOffsets[0], 2n);
});

test('KafkaJS runner accepts sparse offsets after a committed sink checkpoint', async () => {
  const events = [];
  const topic = new DeterministicTopic('orders', 'topic-incarnation-1', 1);
  const sparseRecord = record(0, 8);
  topic.records.push(sparseRecord);
  topic.nextOffsets[0] = 9n;
  const iceberg = new MemorySink('iceberg', events);
  iceberg.offsets.set(0, 7n);
  iceberg.initialized = true;
  iceberg.epoch = 1n;
  const coordinator = new KafkaLakehouseSink(sourceInput, [{
    adapter: iceberg,
    mapRecord: (entry) => ({ offset: entry.offset }),
  }], 1n);
  const consumer = new FakeKafkaJsConsumer(topic, topic.records, [0]);

  await runFastKafkaJsSink(consumer, coordinator, {
    fetchOffsetBounds: async () => [{ partition: 0, low: 0n, high: 9n }],
  });

  assert.deepEqual(iceberg.rows, [{ offset: '8' }]);
  assert.equal(iceberg.offsets.get(0), 9n);
  assert.equal(consumer.groupOffsets[0], 9n);
});

test('KafkaJS runner ignores a cached high watermark after the broker advances', async () => {
  const events = [];
  const topic = new DeterministicTopic('orders', 'topic-incarnation-1', 1);
  const iceberg = new MemorySink('iceberg', events);
  const coordinator = new KafkaLakehouseSink(sourceInput, [{
    adapter: iceberg,
    mapRecord: (entry) => ({ offset: entry.offset }),
  }], 1n);
  const consumer = new FakeKafkaJsConsumer(topic, []);
  let boundsReads = 0;
  consumer.run = async ({ eachBatch }) => {
    await consumer.emit('group_join', {
      payload: { memberAssignment: { orders: [0] } },
    });
    for (const entry of topic.produce(2)) {
      await eachBatch({
        batch: {
          topic: 'orders',
          partition: 0,
          fetchedOffset: entry.offset.toString(),
          messages: [{
            offset: entry.offset.toString(),
            key: entry.key,
            value: entry.value,
          }],
        },
        isRunning: () => true,
        isStale: () => false,
        resolveOffset: () => {},
        heartbeat: async () => {},
      });
    }
  };

  await runFastKafkaJsSink(consumer, coordinator, {
    maxBatchWaitMs: 0,
    fetchOffsetBounds: async () => {
      boundsReads += 1;
      return [{ partition: 0, low: 0n, high: 0n }];
    },
  });

  assert.equal(boundsReads, 1);
  assert.deepEqual(iceberg.rows, [{ offset: '0' }, { offset: '1' }]);
  assert.equal(iceberg.offsets.get(0), 2n);
  assert.equal(consumer.groupOffsets[0], 2n);
});

test('KafkaJS runner accepts a filtered transaction marker after assignment', async () => {
  const events = [];
  const topic = new DeterministicTopic('orders', 'topic-incarnation-1', 1);
  const entry = record(0, 6);
  topic.records.push({ ...entry, offset: 6n });
  topic.nextOffsets[0] = 7n;
  const iceberg = new MemorySink('iceberg', events);
  iceberg.offsets.set(0, 5n);
  iceberg.epoch = 1n;
  iceberg.initialized = true;
  const coordinator = new KafkaLakehouseSink(sourceInput, [{
    adapter: iceberg,
    mapRecord: (value) => ({ offset: value.offset }),
  }], 1n);
  const consumer = new FakeKafkaJsConsumer(topic, topic.records);
  consumer.events.END_BATCH_PROCESS = 'end_batch_process';
  consumer.run = async ({ eachBatch }) => {
    await consumer.emit('group_join', {
      payload: { memberAssignment: { orders: [0] } },
    });
    await consumer.emit('end_batch_process', {
      payload: {
        topic: 'orders',
        partition: 0,
        firstOffset: '5',
        lastOffset: '5',
        batchSize: 0,
      },
    });
    await eachBatch({
      batch: {
        topic: 'orders',
        partition: 0,
        fetchedOffset: '6',
        messages: [{ offset: '6', key: entry.key, value: entry.value }],
      },
      isRunning: () => true,
      isStale: () => false,
      resolveOffset: () => {},
      heartbeat: async () => {},
    });
  };

  await runFastKafkaJsSink(consumer, coordinator, { maxBatchWaitMs: 0 });

  assert.equal(consumer.seekCalls.length, 1);
  assert.equal(consumer.seekCalls[0].offset, '5');
  assert.deepEqual(iceberg.rows, [{ offset: '6' }]);
  assert.equal(iceberg.offsets.get(0), 7n);
  assert.equal(consumer.groupOffsets[0], 7n);
});

test('KafkaJS runner starts at the retained low watermark for a new source', async () => {
  const events = [];
  const topic = new DeterministicTopic('orders', 'topic-incarnation-1', 1);
  const first = record(0, 100);
  topic.records.push(first);
  topic.nextOffsets[0] = 101n;
  const iceberg = new MemorySink('iceberg', events);
  const coordinator = new KafkaLakehouseSink(sourceInput, [{
    adapter: iceberg,
    mapRecord: (entry) => ({ offset: entry.offset }),
  }], 1n);
  const consumer = new FakeKafkaJsConsumer(topic, topic.records, [0]);

  await runFastKafkaJsSink(consumer, coordinator, {
    fetchOffsetBounds: async () => [{ partition: 0, low: 100n, high: 101n }],
  });

  assert.equal(consumer.seekCalls[0].offset, '100');
  assert.equal(iceberg.offsets.get(0), 101n);
  assert.equal(consumer.groupOffsets[0], 101n);
});

test('KafkaJS runner requires bounds to start a new partition at latest', async () => {
  const events = [];
  const topic = new DeterministicTopic('orders', 'topic-incarnation-1', 1);
  topic.produce(2);
  const iceberg = new MemorySink('iceberg', events);
  const coordinator = new KafkaLakehouseSink(sourceInput, [{
    adapter: iceberg,
    mapRecord: (entry) => ({ offset: entry.offset }),
  }], 1n);
  const consumer = new FakeKafkaJsConsumer(topic, topic.records);

  await assert.rejects(
    runFastKafkaJsSink(consumer, coordinator, { initialOffset: 'latest' }),
    (error) => error.code === 'INVALID_ARGUMENT' && /Offset bounds are required/u.test(error.message),
  );
  assert.equal(consumer.commitCalls.length, 0);
});

test('KafkaJS runner handles a broker reset below retained history with bounds', async () => {
  const events = [];
  const topic = new DeterministicTopic('orders', 'topic-incarnation-1', 1);
  topic.records.push(record(0, 100));
  topic.nextOffsets[0] = 101n;
  const iceberg = new MemorySink('iceberg', events);
  const coordinator = new KafkaLakehouseSink(sourceInput, [{
    adapter: iceberg,
    mapRecord: (entry) => ({ offset: entry.offset }),
  }], 1n);
  const consumer = new FakeKafkaJsConsumer(topic, topic.records, [0], {
    lowWatermarks: [100n],
  });

  await runFastKafkaJsSink(consumer, coordinator, {
    fetchOffsetBounds: async () => [{ partition: 0, low: 100n, high: 101n }],
  });

  assert.equal(consumer.seekCalls[0].offset, '100');
  assert.deepEqual(iceberg.rows, [{ offset: '100' }]);
  assert.equal(consumer.groupOffsets[0], 101n);
});

test('KafkaJS runner reports the broker reset when new-source bounds are omitted', async () => {
  const events = [];
  const topic = new DeterministicTopic('orders', 'topic-incarnation-1', 1);
  topic.records.push(record(0, 100));
  topic.nextOffsets[0] = 101n;
  const iceberg = new MemorySink('iceberg', events);
  const coordinator = new KafkaLakehouseSink(sourceInput, [{
    adapter: iceberg,
    mapRecord: (entry) => ({ offset: entry.offset }),
  }], 1n);
  const consumer = new FakeKafkaJsConsumer(topic, topic.records, [0], {
    lowWatermarks: [100n],
  });

  await assert.rejects(runFastKafkaJsSink(consumer, coordinator),
    (error) => error.code === 'BROKER_OFFSET_AHEAD');
  assert.equal(consumer.commitCalls.length, 0);
  assert.deepEqual(iceberg.rows, []);
});

test('KafkaJS runner validates retention only for assigned partitions', async () => {
  const events = [];
  const topic = new DeterministicTopic('orders', 'topic-incarnation-1', 2);
  topic.records.push(record(0, 200));
  topic.nextOffsets = [201n, 201n];
  const iceberg = new MemorySink('iceberg', events);
  iceberg.offsets.set(0, 200n);
  iceberg.offsets.set(1, 0n);
  iceberg.initialized = true;
  iceberg.epoch = 1n;
  const coordinator = new KafkaLakehouseSink(sourceInput, [{
    adapter: iceberg,
    mapRecord: (entry) => ({ offset: entry.offset }),
  }], 1n);
  const consumer = new FakeKafkaJsConsumer(topic, topic.records, [0n, 0n], {
    assignment: [0],
    lowWatermarks: [0n, 100n],
  });

  await runFastKafkaJsSink(consumer, coordinator, {
    fetchOffsetBounds: async () => [
      { partition: 0, low: 0n, high: 201n },
      { partition: 1, low: 100n, high: 201n },
    ],
  });

  assert.deepEqual(consumer.commitCalls[0].map(({ partition, offset }) => [partition, offset]), [
    [0, '201'],
  ]);
  assert.equal(iceberg.offsets.get(1), 0n);
});

test('KafkaJS runner compares in-flight high watermarks to their request checkpoint', async () => {
  const events = [];
  const topic = new DeterministicTopic('orders', 'topic-incarnation-1', 1);
  const produced = topic.produce(2);
  const iceberg = new MemorySink('iceberg', events);
  const coordinator = new KafkaLakehouseSink(sourceInput, [{
    adapter: iceberg,
    mapRecord: (entry) => ({ offset: entry.offset }),
  }], 1n);
  const consumer = new FakeKafkaJsConsumer(topic, produced);
  let boundsReads = 0;
  let resolveStaleBounds;
  const makeBatch = (entry) => ({
    batch: {
      topic: 'orders',
      partition: 0,
      fetchedOffset: entry.offset.toString(),
      messages: [{ offset: entry.offset.toString(), key: entry.key, value: entry.value }],
    },
    isRunning: () => true,
    isStale: () => false,
    resolveOffset: () => {},
    heartbeat: async () => {},
  });
  consumer.run = async ({ eachBatch }) => {
    await consumer.emit('group_join', {
      payload: { memberAssignment: { orders: [0] } },
    });
    const first = eachBatch(makeBatch(produced[0]));
    await new Promise((resolve) => setTimeout(resolve, 15));
    const second = eachBatch(makeBatch(produced[1]));
    while (!resolveStaleBounds) {
      await new Promise((resolve) => setImmediate(resolve));
    }
    await new Promise((resolve) => setTimeout(resolve, 40));
    assert.equal(iceberg.offsets.get(0), 1n);
    resolveStaleBounds([{ partition: 0, low: 0n, high: 0n }]);
    await Promise.all([first, second]);
  };

  await runFastKafkaJsSink(consumer, coordinator, {
    maxBatchWaitMs: 20,
    offsetBoundsCheckIntervalMs: 10,
    fetchOffsetBounds: async () => {
      boundsReads += 1;
      if (boundsReads === 1) {
        return [{ partition: 0, low: 0n, high: 0n }];
      }
      return new Promise((resolve) => { resolveStaleBounds = resolve; });
    },
  });

  assert.equal(boundsReads, 2);
  assert.equal(iceberg.offsets.get(0), 2n);
  assert.equal(consumer.groupOffsets[0], 2n);
});

test('KafkaJS runner commits sink progress when onProgress throws', async () => {
  const events = [];
  const topic = new DeterministicTopic('orders', 'topic-incarnation-1', 1);
  topic.produce(1);
  const iceberg = new MemorySink('iceberg', events);
  const coordinator = new KafkaLakehouseSink(sourceInput, [{
    adapter: iceberg,
    mapRecord: (entry) => ({ offset: entry.offset }),
  }], 1n);
  const consumer = new FakeKafkaJsConsumer(topic, topic.records);
  const progressError = new Error('metrics endpoint unavailable');
  const reported = [];

  await runFastKafkaJsSink(consumer, coordinator, {
    onProgress: () => { throw progressError; },
    onError: (error) => { reported.push(error); },
  });

  assert.equal(consumer.groupOffsets[0], 1n);
  assert.deepEqual(reported, [progressError]);
});

test('KafkaJS runner leaves a stale batch for the next group member', async () => {
  const events = [];
  const topic = new DeterministicTopic('orders', 'topic-incarnation-1', 1);
  topic.produce(1);
  const iceberg = new MemorySink('iceberg', events);
  const coordinator = new KafkaLakehouseSink(sourceInput, [{
    adapter: iceberg,
    mapRecord: (entry) => ({ offset: entry.offset }),
  }], 1n);
  const consumer = new FakeKafkaJsConsumer(topic, topic.records);

  await runFastKafkaJsSink(consumer, coordinator, {
    onProgress: () => { consumer.stale = true; },
  });

  assert.equal(iceberg.offsets.get(0), 1n);
  assert.equal(consumer.groupOffsets[0], 0n);
  assert.equal(consumer.commitCalls.length, 0);
});

test('KafkaJS runner honors an explicit starting offset for a partition', async () => {
  const events = [];
  const topic = new DeterministicTopic('orders', 'topic-incarnation-1', 1);
  const first = record(0, 50);
  topic.records.push(first);
  topic.nextOffsets[0] = 51n;
  const iceberg = new MemorySink('iceberg', events);
  const coordinator = new KafkaLakehouseSink(sourceInput, [{
    adapter: iceberg,
    mapRecord: (entry) => ({ offset: entry.offset }),
  }], 1n);
  const consumer = new FakeKafkaJsConsumer(topic, topic.records, [0]);

  await runFastKafkaJsSink(consumer, coordinator, {
    initialOffsets: new Map([[0, 50n]]),
    fetchOffsetBounds: async () => [{ partition: 0, low: 0n, high: 51n }],
  });

  assert.equal(consumer.seekCalls[0].offset, '50');
  assert.equal(iceberg.offsets.get(0), 51n);
});

test('KafkaJS runner can recover a failed assignment on the next rebalance', async () => {
  const events = [];
  const topic = new DeterministicTopic('orders', 'topic-incarnation-1', 1);
  const produced = topic.produce(1);
  const iceberg = new MemorySink('iceberg', events);
  const coordinator = new KafkaLakehouseSink(sourceInput, [{
    adapter: iceberg,
    mapRecord: (entry) => ({ offset: entry.offset }),
  }], 1n);
  const consumer = new FakeKafkaJsConsumer(topic, produced);
  const assignment = {
    payload: { memberAssignment: { orders: [0] } },
  };
  let boundsCalls = 0;
  consumer.run = async ({ eachBatch }) => {
    await consumer.emit('group_join', assignment);
    await consumer.emit('group_join', assignment);
    const entry = produced[0];
    await eachBatch({
      batch: {
        topic: 'orders',
        partition: 0,
        fetchedOffset: '0',
        messages: [{ offset: entry.offset.toString(), key: entry.key, value: entry.value }],
      },
      isRunning: () => true,
      isStale: () => false,
      resolveOffset: () => {},
      heartbeat: async () => {},
    });
  };

  await runFastKafkaJsSink(consumer, coordinator, {
    fetchOffsetBounds: async () => {
      boundsCalls += 1;
      if (boundsCalls === 1) throw new Error('temporary bounds lookup failure');
      return [{ partition: 0, low: 0n, high: 1n }];
    },
  });

  assert.equal(boundsCalls, 2);
  assert.deepEqual(iceberg.rows, [{ offset: '0' }]);
});

test('KafkaJS runner buffers concurrent partition batches into one sink write', async () => {
  const events = [];
  const topic = new DeterministicTopic('orders', 'topic-incarnation-1', 2);
  const produced = topic.produce(2);
  const iceberg = new MemorySink('iceberg', events);
  const coordinator = new KafkaLakehouseSink(sourceInput, [{
    adapter: iceberg,
    mapRecord: (entry) => ({ partition: entry.partition, offset: entry.offset }),
  }], 1n);
  const consumer = new FakeKafkaJsConsumer(topic, produced);
  let progressCalls = 0;
  let checkpointReads = 0;
  let boundsReads = 0;
  let assigned;
  const readCheckpoints = coordinator.checkpoints.bind(coordinator);
  coordinator.checkpoints = (...args) => {
    checkpointReads += 1;
    return readCheckpoints(...args);
  };
  consumer.run = async ({ eachBatch, partitionsConsumedConcurrently }) => {
    assert.equal(partitionsConsumedConcurrently, 4);
    await consumer.emit('group_join', {
      payload: { memberAssignment: { orders: [0, 1] } },
    });
    await Promise.all(produced.map(async (entry) => eachBatch({
      batch: {
        topic: 'orders',
        partition: entry.partition,
        fetchedOffset: '0',
        messages: [{
          offset: entry.offset.toString(),
          key: entry.key,
          value: entry.value,
        }],
      },
      isRunning: () => true,
      isStale: () => false,
      resolveOffset: () => {},
      heartbeat: async () => {},
    })));
  };

  await runFastKafkaJsSink(consumer, coordinator, {
    maxBatchWaitMs: 20,
    onProgress: () => { progressCalls += 1; },
    onAssignment: (starts) => { assigned = starts; },
    fetchOffsetBounds: async () => {
      boundsReads += 1;
      return [
        { partition: 0, low: 0n, high: 1n },
        { partition: 1, low: 0n, high: 1n },
      ];
    },
  });

  assert.equal(events.length, 1);
  assert.equal(iceberg.rows.length, 2);
  assert.equal(progressCalls, 1);
  assert.equal(checkpointReads, 2);
  assert.equal(boundsReads, 1);
  assert.deepEqual([...assigned], [[0, 0n], [1, 0n]]);
  assert.equal(consumer.commitCalls.length, 1);
  assert.deepEqual(
    consumer.commitCalls[0].map(({ partition, offset }) => [partition, offset]),
    [[0, '1'], [1, '1']],
  );
});
