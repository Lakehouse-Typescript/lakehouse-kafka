import assert from 'node:assert/strict';
import { existsSync } from 'node:fs';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { SQLiteCatalog } from '../../../iceberg-typescript/dist/entrypoints/sql.js';
import { DeltaSinkAdapter, IcebergSinkAdapter, KafkaLakehouseSink, consistentRead } from '../../dist/index.js';

const entry = ['delta-typescript', 'delta typescript', 'delta-lake-ts']
  .map((name) => new URL(`../../../${name}/dist/index.js`, import.meta.url)).find((path) => existsSync(path));
const { createTable, openTable } = await import(entry?.href ?? 'delta-typescript');
const fields = ['id', 'partition', 'offset'];
const deltaSchema = {
  type: 'struct', fields: fields.map((name) => ({ name, type: 'integer', nullable: false, metadata: {} })),
};
const identifier = { namespace: ['stream'], name: 'orders' };
const source = { topic: 'orders', topicIdentity: 'sale', groupId: 'balance' };
const record = (id, partition = 0) => ({ topic: source.topic, partition, offset: (id % 10) - 1, value: id });
const row = ({ value: id, partition, offset }) => ({ id, partition, offset });
const ids = (rows) => rows.map((r) => r.id).sort((a, b) => a - b);

async function fixture(t) {
  const root = await mkdtemp(join(tmpdir(), 'kafka-delta-replay-'));
  t.after(() => rm(root, { force: true, recursive: true }));
  const path = join(root, 'delta');
  await createTable(path, deltaSchema);
  const adapter = async () => new DeltaSinkAdapter(await openTable(path), source);
  return { root, path, adapter };
}

test('a live writer stops after RESTORE and a restart replays removed rows exactly once', async (t) => {
  const { path, adapter } = await fixture(t);
  const writer = await adapter();
  await writer.writeBatch([record(1)], [row(record(1))], 7n);
  const target = await openTable(path);
  const batch = [record(2), record(11, 1)];
  const cached = await writer.writeBatch(batch, batch.map(row), 8n);
  const restored = await (await target.latest()).restore(target.version);
  await restored.checkpoint();
  await assert.rejects(writer.checkpoint(), { code: 'OFFSET_REGRESSION' });
  const fresh = await adapter();
  assert.deepEqual((await fresh.checkpoint()).nextOffsets, new Map([[0, 1n], [1, 0n]]));
  await assert.rejects(fresh.writeBatch(batch, batch.map(row), 7n), { code: 'WRITER_FENCED' });
  await assert.rejects(fresh.writeBatch(batch, batch.map(row), 8n, undefined, cached.checkpoint),
    { code: 'OFFSET_REGRESSION' });
  const replay = [...batch, record(3)];
  assert.equal((await fresh.writeBatch(replay, replay.map(row), 8n)).insertedRows, 3);
  assert.equal((await (await adapter()).writeBatch(replay, replay.map(row), 9n)).insertedRows, 0);
  assert.deepEqual(ids(await (await openTable(path)).read()), [1, 2, 3, 11]);
});

test('older RESTORE with stale offsets stays blocked after another commit and a checkpoint', async (t) => {
  const { path, adapter } = await fixture(t);
  const writer = await adapter();
  await writer.writeBatch([record(1)], [row(record(1))]);
  const target = await openTable(path);
  await writer.writeBatch([record(2)], [row(record(2))]);
  const restored = await (await target.latest()).restore(target.version);
  // Model an external Delta writer that restores only metadata and files.
  const log = join(path, '_delta_log', String(restored.version).padStart(20, '0') + '.json');
  const actions = (await readFile(log, 'utf8')).trim().split('\n');
  await writeFile(log, actions.filter((line) => !JSON.parse(line).txn).join('\n') + '\n');
  const external = await openTable(path);
  await assert.rejects((await adapter()).checkpoint(), { code: 'INVALID_CHECKPOINT' });
  await (await external.append([row(record(9))])).checkpoint();
  const fresh = await adapter();
  await assert.rejects(fresh.writeBatch([record(3)], [row(record(3))]), { code: 'INVALID_CHECKPOINT' });
  assert.deepEqual(ids(await (await openTable(path)).read()), [1, 9]);
  await rm(log);
  await assert.rejects((await adapter()).checkpoint(), { code: 'INVALID_CHECKPOINT' });
});

test('pinned reads keep both event streams aligned across partial publication, restore and recovery', async (t) => {
  const { root, path, adapter } = await fixture(t);
  const catalog = await SQLiteCatalog.open(join(root, 'catalog.db'), { warehouse: join(root, 'warehouse') });
  t.after(() => catalog.close());
  await catalog.createNamespace(identifier.namespace);
  await catalog.createTable(identifier, {
    type: 'struct', 'schema-id': 0,
    fields: fields.map((name, i) => ({ name, id: i + 1, type: 'int', required: true })),
  }, { formatVersion: 2 });
  const ice = new IcebergSinkAdapter(catalog, identifier, source);
  const sink = (delta) => new KafkaLakehouseSink(source, [ice, delta].map((adapter) => ({ adapter, mapRecord: row })));
  const delta = await adapter();
  await sink(delta).processBatch([record(1)]);
  const target = await openTable(path);
  const batch = [record(2), record(11, 1)];
  const failed = await adapter();
  failed.writeBatch = async () => { throw new Error('Delta unavailable'); };
  await assert.rejects(sink(failed).processBatch(batch), { code: 'SINK_COMMIT_FAILED' });
  const partial = await consistentRead(ice, delta);
  assert.deepEqual(partial.nextOffsets, new Map([[0, 1n], [1, 0n]]));
  assert.equal(partial.includes({ topicIdentity: 'other', partition: 0, offset: 0 }), false);
  assert.equal(partial.includes({ topicIdentity: 'sale', partition: 1, offset: 0 }), false);
  assert.equal(partial.includes({ topicIdentity: 'sale', partition: 0, offset: 1 }), false);
  assert.equal(partial.includes({ topicIdentity: 'sale', partition: 0, offset: 0 }), true);
  async function check(point, expected) {
    const table = await catalog.loadTable(identifier);
    const snapshot = await (await openTable(path)).atVersion(point.deltaVersion);
    assert.equal(table.metadata['table-uuid'], point.icebergTableUuid);
    assert.equal(snapshot.metadata.id, point.deltaTableId);
    const keep = (r) => point.includes({ ...r, topicIdentity: 'sale' });
    assert.deepEqual(ids((await Array.fromAsync(table.scan({ snapshotId: point.icebergSnapshotId }))).filter(keep)), expected);
    assert.deepEqual(ids((await snapshot.read()).filter(keep)), expected);
  }
  await check(partial, [1]);
  await sink(delta).processBatch(batch);
  const full = await consistentRead(ice, delta);
  await check(full, [1, 2, 11]);
  await (await target.latest()).restore(target.version);
  await assert.rejects(consistentRead(ice, delta), { code: 'OFFSET_REGRESSION' });
  const fresh = await adapter();
  await check(await consistentRead(ice, fresh), [1]);
  await sink(fresh).processBatch([...batch, record(3)]);
  await check(await consistentRead(ice, fresh), [1, 2, 3, 11]);
  await check(partial, [1]);
  await check(full, [1, 2, 11]);
});
