import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { IcebergSinkAdapter } from '../../dist/index.js';
import { SKIPPED_ROW } from '../../dist/skipped-row.js';

const { SQLiteCatalog } = await import(
  process.env.ICEBERG_SQLITE_MODULE ?? 'iceberg-typescript/catalog-sql'
);

test('commits SQLite rows and checkpoints together and resumes without duplicates', async (t) => {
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
  const record = (offset) => ({
    topic: 'orders', partition: 0, offset: String(offset),
    key: null, value: Buffer.from(String(offset)), timestamp: '1700000000000',
  });
  const sink = new IcebergSinkAdapter(catalog, identifier, source);
  await sink.writeBatch([record(0), record(1)], [{ id: 1n }, { id: 2n }]);
  const restarted = new IcebergSinkAdapter(catalog, identifier, source);
  await restarted.writeBatch([record(0), record(1), record(2)],
    [{ id: 1n }, { id: 2n }, { id: 3n }]);
  await restarted.writeBatch([record(3)], [SKIPPED_ROW]);
  assert.equal((await restarted.checkpoint()).nextOffsets.get(0), 4n);
  const table = await catalog.loadTable(identifier);
  const rows = await Array.fromAsync(table.scan());
  assert.deepEqual(rows.map((row) => row.id).sort(), [1n, 2n, 3n]);
});
