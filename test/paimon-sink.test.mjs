import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaLakehouseSink, PaimonSinkAdapter, runKafkaJsSink } from '../dist/index.js';
import { DeterministicTopic, FakeKafkaJsConsumer } from './support/fake-kafka.mjs';

const source = { topic: 'orders', groupId: 'warehouse', topicIdentity: 'v1' };
const record = (offset, partition = 0) => ({ topic: 'orders', partition, offset, value: null });
const key = 'lakehouse-kafka.v1.orders';
const conflict = () => Object.assign(new Error('raced'), { code: 'CONFLICT' });

// Each handle pins an immutable version of the in-memory history, just like a Paimon table.
function fixture() {
  const history = [];
  const calls = [];
  let beforeAppend;
  let lookupError;
  function handle(snapshotId = history.length) {
    return {
      snapshotId,
      snapshot: history[snapshotId - 1],
      async refresh() { return handle(); },
      async latestProperty(name) {
        if (lookupError) {
          const error = lookupError;
          lookupError = undefined;
          throw error;
        }
        for (let id = snapshotId; id; id--) {
          const value = history[id - 1].properties[name];
          if (value !== undefined) { return { snapshotId: id, value }; }
        }
      },
      async append(rows, options) {
        calls.push({ rows, ...options });
        const intercept = beforeAppend;
        beforeAppend = undefined;
        const other = await intercept?.(this, rows, options);
        if (other) { return other; }
        if (snapshotId !== history.length) { throw conflict(); }
        history.push({ rows, properties: options.properties });
        return handle();
      },
    };
  }
  const create = (options, input = source) => new PaimonSinkAdapter(handle(), input, options);
  return {
    create, handle, history, calls,
    before(fn) { beforeAppend = fn; },
    failNextLookup(error) { lookupError = error; },
    save(value) { history.push({ properties: { [key]: value } }); },
  };
}

test('Paimon preserves independent offsets across compaction, group changes and exact retries', async () => {
  const db = fixture();
  const adapter = db.create({ name: 'audit' });
  const id = 9_007_199_254_740_993n;
  const records = [record(id), record(String(id)), record(2, 3), record(id + 1n)];
  const rows = [{ id }, { id }, { id: null }, { id: 0n }];
  const result = await adapter.writeBatch(records, rows, 10n);
  assert.equal(result.insertedRows, 3);
  assert.ok(adapter.streamId);
  const next = new Map([[0, id + 2n], [3, 3n]]);
  assert.deepEqual(result.checkpoint.nextOffsets, next);
  assert.equal(result.checkpoint.sink, 'audit');
  assert.deepEqual(db.calls[0].rows, [rows[0], rows[2], rows[3]]);
  db.history.push({ properties: { cause: 'compaction' } });
  const restored = db.create({ expectedStreamId: adapter.streamId }, { ...source, groupId: 'new' });
  assert.deepEqual((await restored.checkpoint()).nextOffsets, next);
  const retry = await restored.writeBatch(records, rows, 10);
  assert.equal(retry.insertedRows, 0);
  assert.equal(retry.commitId, result.commitId);
  assert.equal(db.calls.length, 1);
  await assert.rejects(restored.writeBatch(records, rows, 8), { code: 'WRITER_FENCED' });
  await assert.rejects(db.create({}, { ...source, topicIdentity: 'v2' }).checkpoint(), { code: 'TOPIC_RECREATED' });
  await assert.rejects(db.create({ expectedStreamId: 'unrelated' }).checkpoint(), { code: 'TABLE_REPLACED' });
  db.history.length = 0;
  await assert.rejects(restored.checkpoint(), { code: 'TABLE_REPLACED' });
});

test('rowless checkpoints advance the group only after a confirmed snapshot', async () => {
  const db = fixture();
  const adapter = db.create();
  const sink = new KafkaLakehouseSink(source, [{ adapter, mapRecord: () => undefined }]);
  const records = [record(0), record(1)];
  const first = await sink.processBatch(records);
  assert.equal(first.safeOffsets.get(0), 2n);
  assert.equal(db.calls[0].commitEmpty, true);
  assert.deepEqual(db.calls[0].rows, []);
  assert.equal((await sink.processBatch(records)).safeOffsets.get(0), 2n);
  assert.equal(db.calls.length, 1);
  db.history.length = 0;
  await assert.rejects(sink.processBatch(records), error => error.statuses.get('paimon').error.code === 'TABLE_REPLACED');
});

test('pending offsets are recalculated after a conflict, including a concurrent prefix', async () => {
  const db = fixture();
  const adapter = db.create();
  const rows = [{ id: 1n }, { id: 2n }];
  db.before(async () => {
    await db.create().writeBatch([record(0)], [rows[0]], 1n);
    rows[1].id = 77n;
  });
  const result = await adapter.writeBatch([record(0), record(1)], rows, 2n);
  assert.equal(result.insertedRows, 1);
  assert.equal(result.checkpoint.nextOffsets.get(0), 2n);
  assert.deepEqual(db.history.flatMap(x => x.rows), [{ id: 1n }, { id: 2n }]);
  db.before(async () => { await db.create().writeBatch([record(2)], [{ id: 3n }], 4n); });
  await assert.rejects(adapter.writeBatch([record(2)], [{ id: 3n }], 2n), { code: 'WRITER_FENCED' });
});

test('a missing acknowledgement can be replayed without applying the rows twice', async () => {
  const db = fixture();
  db.before(async (table, rows, options) => {
    await table.append(rows, options);
    throw Object.assign(new Error('lost ACK'), { code: 'COMMIT_STATE_UNKNOWN' });
  });
  const publish = () => db.create().writeBatch([record(1)], [{ id: 1n }]);
  await assert.rejects(publish(), /lost ACK/);
  assert.equal((await publish()).insertedRows, 0);
  assert.equal(db.history.length, 1);
});

test('Paimon stops on an unconfirmed write, exhausted conflict, expired checkpoint or storage error', async () => {
  const db = fixture();
  const write = () => db.create({ conflictRetries: 0 }).writeBatch([record(0)], [{ id: 1n }]);
  for (const response of [db.handle(), { snapshotId: 1 }, { snapshotId: 1, snapshot: { properties: {} } }]) {
    db.before(() => response);
    await assert.rejects(write(), { code: 'SINK_COMMIT_FAILED' });
  }
  for (const snapshotId of [undefined, NaN, 1.5, '1']) {
    db.before((table, rows, { properties }) => ({ snapshotId, snapshot: { properties } }));
    await assert.rejects(write(), { code: 'SINK_COMMIT_FAILED' });
  }
  db.before(() => { throw conflict(); });
  await assert.rejects(write(), { code: 'COMMIT_CONFLICT' });
  for (const cause of [Object.assign(new Error(), { code: 'COMMIT_STATE_UNKNOWN' }), new DOMException('', 'AbortError')]) {
    const wrapped = Object.assign(conflict(), { cause });
    db.before(() => { throw wrapped; });
    await assert.rejects(write(), error => error === wrapped);
  }
  db.failNextLookup(new Error('offline'));
  await assert.rejects(write(), /offline/);
  db.failNextLookup(Object.assign(new Error(), { code: 'NOT_FOUND' }));
  await assert.rejects(write(), { code: 'CHECKPOINT_EXPIRED' });
});

for (const code of ['CHECKPOINT_EXPIRED', 'SINK_COMMIT_FAILED', 'ABORT_ERR']) {
  test(`Paimon leaves the group offset in place on ${code} and replays every row`, async () => {
    const db = fixture();
    const topic = new DeterministicTopic(source.topic, source.topicIdentity, 1);
    const records = topic.produce(3);
    const consumer = new FakeKafkaJsConsumer(topic, records);
    let decisions = 0;
    let retries = 0;
    function writer(injectFailure) {
      return new KafkaLakehouseSink(source, [{
        adapter: db.create(),
        mapRecord({ offset }) {
          if (injectFailure && offset === '0') {
            if (code === 'CHECKPOINT_EXPIRED') {
              db.failNextLookup({ code: 'NOT_FOUND' });
            } else if (code === 'SINK_COMMIT_FAILED') {
              db.before(table => table);
            } else {
              db.before(() => { throw Object.assign(new Error('cancelled'), { code }); });
            }
          }
          return { id: BigInt(offset) };
        },
      }], { onPoisonBatch() { decisions++; return 'skip'; } });
    }
    await assert.rejects(runKafkaJsSink(consumer, writer(true), {
      maxBatchWaitMs: 0,
      destinationRetry: { maxRetries: 1, initialBackoffMs: 1, shouldRetry() { retries++; return true; } },
    }), error => error.statuses.get('paimon').error.code === code);
    assert.equal(decisions, 0);
    assert.equal(retries, 0);
    assert.deepEqual(consumer.resolved, []);
    assert.deepEqual(consumer.commitCalls, []);
    assert.deepEqual(db.history, []);

    const restarted = new FakeKafkaJsConsumer(topic, records, consumer.groupOffsets);
    await runKafkaJsSink(restarted, writer(false), { maxBatchWaitMs: 0 });
    assert.deepEqual(restarted.groupOffsets, [3n]);
    assert.deepEqual(db.history.flatMap(snapshot => snapshot.rows), [{ id: 0n }, { id: 1n }, { id: 2n }]);
  });
}

test('Paimon only accepts a checkpoint from the history pinned by the refreshed table', async () => {
  const db = fixture();
  await db.create().writeBatch([record(0)], [{}]);
  const value = db.history[0].properties[key];
  for (const [snapshotId, property] of [
    [NaN, undefined], [-1, undefined], [1, null], [1, { snapshotId: 1, value: null }],
    [1, { value }], [1, { snapshotId: 0, value }], [1, { snapshotId: 2, value }],
  ]) {
    const table = {
      ...db.handle(), snapshotId,
      async refresh() { return this; },
      async latestProperty() { return property; },
    };
    const adapter = new PaimonSinkAdapter(table, source, { initialization: 'allow-existing' });
    await assert.rejects(adapter.checkpoint(), { code: 'INVALID_CHECKPOINT' });
  }
});

test('Paimon validates source positions, initialization and retained generations', async () => {
  const db = fixture();
  const invalid = { code: 'INVALID_ARGUMENT' };
  assert.throws(() => new PaimonSinkAdapter({}, source), invalid);
  for (const expectedStreamId of ['', 1]) { assert.throws(() => db.create({ expectedStreamId }), invalid); }
  const sink = db.create();
  await assert.rejects(sink.writeBatch([record(2), record(1)], [{}, {}]), invalid);
  await assert.rejects(sink.writeBatch([{ ...record(0), topic: 'other' }], [{}]), invalid);
  db.history.push({ properties: {} });
  await assert.rejects(sink.checkpoint(), { code: 'UNINITIALIZED_TABLE' });
  const existing = db.create({ initialization: 'allow-existing' });
  const first = await existing.writeBatch([record(0)], [{}], 7n);
  const next = await existing.writeBatch([record(1)], [{}], 9n);
  const encoded = db.history.at(-1).properties[key];
  const value = JSON.parse(encoded);
  db.save(JSON.stringify({ ...value, epoch: '8' }));
  await assert.rejects(existing.checkpoint(), { code: 'OFFSET_REGRESSION' });
  await assert.rejects(db.create().writeBatch([record(2)], [{}], 10n, undefined, next.checkpoint),
    { code: 'WRITER_FENCED' });
  db.history.length = 2;
  await assert.rejects(existing.checkpoint(), { code: 'OFFSET_REGRESSION' });
  await assert.rejects(db.create().writeBatch([record(2)], [{}], 10n, undefined, next.checkpoint),
    { code: 'OFFSET_REGRESSION' });
  assert.equal(first.checkpoint.nextOffsets.get(0), 1n);
  for (const bad of ['{', ...[{ streamId: '' }, { streamId: 2 }, { offsets: [] }, { topic: 'wrong' }]
    .map(extra => JSON.stringify({ ...value, ...extra }))]) {
    db.save(bad);
    await assert.rejects(db.create().checkpoint(), { code: 'INVALID_CHECKPOINT' });
  }
});
