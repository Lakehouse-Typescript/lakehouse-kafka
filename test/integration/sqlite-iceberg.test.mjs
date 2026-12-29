import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { IcebergSinkAdapter, KafkaLakehouseSink } from '../../dist/index.js';
import { SKIPPED_ROW } from '../../dist/skipped-row.js';

const { SQLiteCatalog } = await import(
  process.env.ICEBERG_SQLITE_MODULE ?? 'iceberg-typescript/catalog-sql'
);

async function fixture(t) {
  const root = await mkdtemp(join(tmpdir(), 'lakehouse-sqlite-sink-'));
  const database = join(root, 'catalog.db');
  const warehouse = join(root, 'warehouse');
  const catalog = await SQLiteCatalog.open(database, { warehouse });
  t.after(async () => {
    catalog.close();
    await rm(root, { recursive: true, force: true });
  });
  const identifier = { namespace: ['stream'], name: 'orders' };
  await catalog.createNamespace(identifier.namespace);
  await catalog.createTable(identifier, {
    type: 'struct', 'schema-id': 0,
    fields: [{ id: 1, name: 'id', type: 'long', required: true }],
  }, { formatVersion: 2 });
  const source = { topic: 'orders', groupId: 'sink', topicIdentity: 'orders-1' };
  const open = (options) => new IcebergSinkAdapter(catalog, identifier, source, options);
  const table = () => catalog.loadTable(identifier);
  const ids = async () => (await Array.fromAsync((await table()).scan())).map((row) => row.id).sort();
  return { open, table, ids, source };
}

const record = (offset, partition = 0) => ({
  topic: 'orders', partition, offset: String(offset),
  key: null, value: Buffer.from(String(offset)), timestamp: '1700000000000',
});

async function expireHistory(table) {
  const now = Date.now() + 1000;
  const retained = await table.expireSnapshots({ olderThan: now, now, retainLast: 1 });
  assert.equal(retained.metadata.snapshots.length, 1);
}

test('commits SQLite rows and checkpoints together and resumes without duplicates', async (t) => {
  const { open, ids } = await fixture(t);
  const sink = open();
  await sink.writeBatch([record(0), record(1)], [{ id: 1n }, { id: 2n }]);
  const restarted = open();
  await restarted.writeBatch([record(0), record(1), record(2)],
    [{ id: 1n }, { id: 2n }, { id: 3n }]);
  await restarted.writeBatch([record(3)], [SKIPPED_ROW]);
  assert.equal((await restarted.checkpoint()).nextOffsets.get(0), 4n);
  assert.deepEqual(await ids(), [1n, 2n, 3n]);
});

test('a live sink stops on rollback and a fresh sink replays the missing rows', async (t) => {
  const { open, table, ids, source } = await fixture(t);
  const writer = () => new KafkaLakehouseSink(source, [{
    adapter: open(), mapRecord: ({ offset }) => ({ id: BigInt(offset) }),
  }], { onPoisonBatch: () => assert.fail('A rollback requires operator review') });
  const sink = writer();
  await sink.processBatch([record(0)]);
  const first = (await table()).currentSnapshot()['snapshot-id'];
  const committed = await sink.processBatch([record(1)]);
  assert.equal(committed.safeOffsets.get(0), 2n);
  await (await table()).rollback(first);

  await assert.rejects(sink.processBatch([record(2)]),
    error => error.statuses.get('iceberg').error.code === 'OFFSET_REGRESSION');
  assert.deepEqual(await ids(), [0n]);
  const resumed = writer();
  assert.equal((await resumed.checkpoints()).get('iceberg').nextOffsets.get(0), 1n);
  assert.equal((await resumed.processBatch([record(1), record(2)])).safeOffsets.get(0), 3n);
  assert.equal((await resumed.processBatch([record(1)])).statuses.get('iceberg').insertedRows, 0);
  assert.deepEqual(await ids(), [0n, 1n, 2n]);
});

test('promoting a branch with the same final Kafka batch replays only its missing partition', async (t) => {
  const { open, table, ids } = await fixture(t);
  const main = open();
  await main.writeBatch([record(0)], [{ id: 0n }]);
  const base = await table();
  await base.createRef('dev', base.currentSnapshot()['snapshot-id'], 'branch');
  await main.writeBatch([record(0, 1)], [{ id: 10n }]);
  const a = await main.writeBatch([record(1)], [{ id: 1n }]);
  const b = await open({ branch: 'dev' }).writeBatch([record(1)], [{ id: 1n }]);
  assert.equal(a.commitId, b.commitId);

  const fork = await table();
  await fork.setCurrentSnapshot(fork.metadata.refs.dev['snapshot-id']);
  assert.deepEqual(await ids(), [0n, 1n]);
  const resumed = open();
  assert.deepEqual([...(await resumed.checkpoint()).nextOffsets], [[0, 2n]]);
  const replay = await resumed.writeBatch([record(1), record(0, 1)], [{ id: 1n }, { id: 10n }]);
  assert.equal(replay.insertedRows, 1);
  assert.deepEqual(await ids(), [0n, 1n, 10n]);
});

test('rollback followed by snapshot expiration leaves a stale property for review', async (t) => {
  const { open, table, ids } = await fixture(t);
  const sink = open();
  await sink.writeBatch([record(0)], [{ id: 0n }]);
  const first = (await table()).currentSnapshot()['snapshot-id'];
  await sink.writeBatch([record(1)], [{ id: 1n }]);
  const rolledBack = await (await table()).rollback(first);
  const external = await rolledBack.append([{ id: 99n }]);
  assert.equal((await open().checkpoint()).nextOffsets.get(0), 1n);
  await expireHistory(external);
  for (const adapter of [sink, open(), open({ initialization: 'allow-existing' })]) {
    await assert.rejects(adapter.checkpoint(), {
      code: 'CHECKPOINT_EXPIRED', message: /Restore the branch history/u,
    });
    await assert.rejects(adapter.writeBatch([record(1)], [{ id: 1n }]), { code: 'CHECKPOINT_EXPIRED' });
  }
  assert.deepEqual(await ids(), [0n, 99n]);
});

test('a compacted table recovers the exact parent checkpoint after snapshot expiration', async (t) => {
  const { open, table, ids } = await fixture(t);
  const sink = open();
  await sink.writeBatch([record(0)], [{ id: 0n }]);
  await sink.writeBatch([record(1)], [{ id: 1n }]);
  const committed = await table();
  const compacted = await committed.compact({ selection: { rewriteAll: true } });
  assert.equal(compacted.currentSnapshot()['parent-snapshot-id'], committed.currentSnapshot()['snapshot-id']);
  await expireHistory(compacted);
  const resumed = open();
  assert.equal((await resumed.checkpoint()).nextOffsets.get(0), 2n);
  const replay = await resumed.writeBatch([record(1), record(2)], [{ id: 1n }, { id: 2n }]);
  assert.equal(replay.insertedRows, 1);
  assert.deepEqual(await ids(), [0n, 1n, 2n]);
});

for (const prior of ['external data', 'a Kafka checkpoint']) {
  test(`a removed branch's checkpoint survives promotion over ${prior} and expiration`, async (t) => {
    const { open, table, ids } = await fixture(t);
    if (prior === 'external data') await (await table()).append([{ id: 0n }]);
    else await open().writeBatch([record(0)], [{ id: 0n }]);
    const base = await table();
    await base.createRef('ingest', base.currentSnapshot()['snapshot-id'], 'branch');
    const writer = open({ branch: 'ingest', initialization: 'allow-existing' });
    await writer.writeBatch([record(1)], [{ id: 1n }], 3n);
    const promoted = await (await table()).fastForwardBranch('main', 'ingest');
    const main = await promoted.removeRef('ingest');
    await expireHistory(await main.compact({ selection: { rewriteAll: true } }));

    const resumed = open({ initialization: 'allow-existing' });
    const replay = await resumed.writeBatch([record(1)], [{ id: 1n }], 3n);
    assert.equal(replay.insertedRows, 0);
    assert.deepEqual(await ids(), [0n, 1n]);
    const checkpoint = await open().checkpoint();
    assert.equal(checkpoint.writerEpoch, 3n);
    assert.equal(checkpoint.nextOffsets.get(0), 2n);

    // A second expiration removes the last link to the promoted checkpoint.
    await expireHistory(await (await table()).append([{ id: 2n }]));
    const restarted = open({ initialization: 'allow-existing' });
    await assert.rejects(restarted.checkpoint(), { code: 'CHECKPOINT_EXPIRED' });
    await assert.rejects(restarted.writeBatch([record(1)], [{ id: 1n }], 3n), { code: 'CHECKPOINT_EXPIRED' });
    assert.deepEqual(await ids(), [0n, 1n, 2n]);
  });
}
