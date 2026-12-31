import assert from 'node:assert/strict';
import test from 'node:test';
import { CassandraSinkAdapter, KafkaLakehouseSink, schemaRegistryMapper } from '../dist/index.js';

const source = { topic: 'orders', groupId: 'warehouse', topicIdentity: 'v1' };
const record = (offset, partition = 0) => ({ topic: 'orders', partition, offset, value: Buffer.of(1) });
const options = { table: 'orders', columns: ['id'] };
const create = (session, extra = {}) => new CassandraSinkAdapter(session, source, { ...options, ...extra });

class Session {
  value = null;
  tableId = 't1';
  calls = [];
  conflict = false;

  readStreamCheckpoint(table, key) {
    assert.equal(key, 'lakehouse-kafka.v1.orders');
    assert.ok(table);
    return { tableId: this.tableId, value: this.value };
  }

  commitStreamBatch(table, key, token, next, statements) {
    assert.deepEqual(token, this.readStreamCheckpoint(table, key));
    if (this.conflict) return false;
    this.calls.push({ table, statements });
    this.value = next;
    return true;
  }
}

test('Cassandra binds exact names and values, deduplicates and resumes across consumer groups', async () => {
  const session = new Session();
  const columns = ['id', 'buyer"name'];
  const config = { table: 'Order"Book', columns, name: 'latest', expectedTableId: 't1' };
  const sink = create(session, config);
  columns[1] = 'changed';
  assert.deepEqual(await sink.checkpoint(), {
    sink: 'latest', initialized: false, writerEpoch: 0n, nextOffsets: new Map(),
  });
  const id = 9007199254740993n;
  const records = [record(id), record(id), record(3, 1), record(id + 1n)];
  const first = { id, 'buyer"name': 'Zulu' };
  let reads = 0;
  const rows = [first, first, { id: 42n, 'buyer"name': null }, { id, get 'buyer"name'() { reads++; return 'Alpha'; } }];
  const result = await sink.writeBatch(records, rows, 8n);
  assert.equal(reads, 1);
  assert.equal(result.insertedRows, 3);
  assert.deepEqual(result.checkpoint.nextOffsets, new Map([[0, id + 2n], [1, 4n]]));
  const cql = 'INSERT INTO "Order""Book" ("id", "buyer""name") VALUES (?, ?)';
  assert.deepEqual(session.calls, [{ table: config.table, statements: [
    { cql, params: [id, 'Zulu'] }, { cql, params: [42n, null] }, { cql, params: [id, 'Alpha'] },
  ] }]);
  const restarted = new CassandraSinkAdapter(session, { ...source, groupId: 'new' }, config);
  const replay = await restarted.writeBatch(records, rows, 8);
  assert.equal(replay.insertedRows, 0);
  assert.equal(replay.commitId, result.commitId);
  assert.deepEqual(replay.checkpoint, result.checkpoint);
  assert.equal(session.calls.length, 1);
  assert.equal(reads, 1);
});

test('Cassandra checkpoints tombstones and filtered values even for a rowless batch', async () => {
  const session = new Session();
  const adapter = create(session);
  const map = schemaRegistryMapper({
    async decode() { return { schemaType: 'JSON', schemaId: 1, value: 5 }; },
  });
  const sink = new KafkaLakehouseSink(source, [{ adapter, mapRecord: map(() => undefined) }]);
  const records = [{ ...record(0), value: null }, record(1)];
  assert.equal((await sink.processBatch(records)).safeOffsets.get(0), 2n);
  assert.deepEqual(session.calls, [{ table: 'orders', statements: [] }]);
  await sink.processBatch(records);
  assert.equal(session.calls.length, 1);
  session.value = null;
  await assert.rejects(adapter.checkpoint(), { code: 'OFFSET_REGRESSION' });
});

test('Cassandra rejects conflicting, stale and regressed checkpoints', async () => {
  const session = new Session();
  const sink = create(session);
  session.conflict = true;
  const write = epoch => sink.writeBatch([record(0)], [{ id: 1 }], epoch);
  await assert.rejects(write(9), { code: 'COMMIT_CONFLICT' });
  assert.equal(session.value, null);
  session.conflict = false;
  const { checkpoint } = await write(7);
  await assert.rejects(write(6), { code: 'WRITER_FENCED' });
  const other = new CassandraSinkAdapter(session, { ...source, topicIdentity: 'new' }, options);
  await assert.rejects(other.checkpoint(), { code: 'TOPIC_RECREATED' });
  session.value = JSON.stringify({ ...JSON.parse(session.value), epoch: '6' });
  await assert.rejects(sink.checkpoint(), { code: 'OFFSET_REGRESSION' });
  await assert.rejects(create(session).writeBatch([record(1)], [{ id: 2 }], 7, undefined, checkpoint),
    { code: 'WRITER_FENCED' });
  session.value = null;
  await assert.rejects(create(session).writeBatch([], [], 7, undefined, checkpoint), { code: 'OFFSET_REGRESSION' });
  session.tableId = 't2';
  await assert.rejects(sink.checkpoint(), { code: 'TABLE_REPLACED' });
  await assert.rejects(create(session, { expectedTableId: 't1' }).checkpoint(), { code: 'TABLE_REPLACED' });
  assert.equal(session.calls.length, 1);
});

test('Cassandra validates config, rows and per-partition order before committing', async () => {
  const session = new Session();
  const error = { code: 'INVALID_ARGUMENT' };
  for (const extra of [{ table: '' }, { table: null }, { columns: ['x\0y'] }, { columns: [] },
    { columns: null }, { columns: ['a', 'a'] }, { expectedTableId: 1 }, { expectedTableId: ' ' }]) {
    assert.throws(() => create(session, extra), error);
  }
  const sink = create(session);
  for (const row of [{}, { id: undefined }, Object.create({ id: 1 })]) {
    await assert.rejects(sink.writeBatch([record(0)], [row]), error);
  }
  await assert.rejects(sink.writeBatch([record(2), record(1)], [{ id: 2 }, { id: 1 }]), error);
  await assert.rejects(sink.writeBatch([{ ...record(0), topic: 'other' }], [{ id: 1 }]), error);
  assert.deepEqual(session.calls, []);
});

test('Cassandra treats malformed persisted values as errors', async () => {
  const session = new Session();
  const base = { v: 1, topic: 'orders', identity: 'v1', epoch: '5', offsets: [[0, '1']] };
  for (const extra of [{ v: 2 }, { topic: 'other' }, { identity: 1 }, { identity: '' },
    { epoch: -1 }, { epoch: '1.1' }, { offsets: {} }, ...[
      [null], [[]], [[-1, '2']], [[1.5, '3']], [[0, 7]], [[0, '-3']], [[0, '1'], [0, '2']],
    ].map(offsets => ({ offsets })), null, 'invalid']) {
    session.value = extra === 'invalid' ? '{' : JSON.stringify(extra && { ...base, ...extra });
    await assert.rejects(create(session).checkpoint(), { code: 'INVALID_CHECKPOINT' });
  }
});
