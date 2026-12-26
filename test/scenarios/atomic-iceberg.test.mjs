import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { SQLiteCatalog } from 'iceberg-typescript/catalog-sql';
import { RestCatalog } from 'iceberg-typescript/rest';
import { createIcebergRestHandler } from 'iceberg-typescript/server';
import { KafkaLakehouseSink, SinkFanoutError } from '../../dist/index.js';

const source = { topic: 'orders', groupId: 'writer', topicIdentity: 'orders-1' };
const ids = ['orders', 'ledger'].map((name) => ({ namespace: ['stream'], name }));
const records = Array.from({ length: 100 }, (_, index) => ({
  topic: source.topic, partition: index % 2, offset: BigInt(index >> 1), value: BigInt(index),
}));

for (const mode of ['SQLite', 'REST']) {
  test(`atomic ${mode} Iceberg writes roll back, resume, and advance filtered tables`, async (t) => {
    const root = await mkdtemp(join(tmpdir(), 'atomic-iceberg-'));
    const catalog = await SQLiteCatalog.open(join(root, 'catalog.db'), { warehouse: join(root, 'warehouse') });
    t.after(async () => {
      catalog.close();
      await rm(root, { recursive: true, force: true });
    });
    await catalog.createNamespace(['stream']);
    for (const id of ids) {
      await catalog.createTable(id, {
        type: 'struct', 'schema-id': 0,
        fields: [{ id: 1, name: 'id', type: 'long', required: true }],
      }, { formatVersion: 2 });
    }

    const posts = [];
    const handler = createIcebergRestHandler(catalog, { allowUnauthenticated: true });
    const client = mode === 'SQLite' ? catalog : await RestCatalog.connect('http://localhost', {
      allowLocalFileIO: true,
      fetch: async (input, init) => {
        const request = new Request(input, init);
        if (request.method === 'POST') posts.push(new URL(request.url).pathname);
        return handler(request);
      },
    });
    const sink = (mapLedger) => KafkaLakehouseSink.atomicIceberg(source, client, [
      { name: 'orders', identifier: ids[0], mapRecord: (r) => ({ id: r.value }) },
      { name: 'ledger', identifier: ids[1], mapRecord: mapLedger },
    ]);
    const readIds = async (id) => {
      const table = await catalog.loadTable(id);
      const rows = await Array.fromAsync(table.scan());
      return rows.map(({ id }) => Number(id)).sort((a, b) => a - b);
    };

    // The second table fails validation after staging rows in the first one.
    const broken = sink(() => ({ id: null }));
    await assert.rejects(broken.processBatch(records), (error) => {
      assert.ok(error instanceof SinkFanoutError);
      for (const progress of error.statuses.values()) assert.equal(progress.state, 'failed');
      return true;
    });
    for (const id of ids) assert.deepEqual(await readIds(id), []);
    for (const checkpoint of (await broken.checkpoints()).values()) {
      assert.equal(checkpoint.initialized, false);
    }

    const mapLedger = (r) => r.partition === 1 ? { id: r.value } : undefined;
    const committed = await sink(mapLedger).processBatch([...records, ...records]);
    assert.equal(committed.statuses.get('orders').insertedRows, 100);
    assert.equal(committed.statuses.get('ledger').insertedRows, 50);
    assert.deepEqual(committed.safeOffsets, new Map([[0, 50n], [1, 50n]]));

    const restarted = sink(mapLedger);
    const next = { topic: 'orders', partition: 0, offset: 50n, value: 100n };
    const result = await restarted.processBatch([...records, next]);
    assert.equal(result.statuses.get('orders').insertedRows, 1);
    assert.equal(result.statuses.get('ledger').insertedRows, 0);
    assert.equal(result.safeOffsets.get(0), 51n);
    const replay = await sink(mapLedger).processBatch([...records, next]);
    for (const status of replay.statuses.values()) {
      assert.equal(status.insertedRows, 0);
      assert.deepEqual(status.checkpoint.nextOffsets, new Map([[0, 51n], [1, 50n]]));
    }
    assert.deepEqual(await readIds(ids[0]), Array.from({ length: 101 }, (_, i) => i));
    assert.deepEqual(await readIds(ids[1]), Array.from({ length: 50 }, (_, i) => 2 * i + 1));
    if (mode === 'REST') {
      assert.equal(posts.filter((path) => path.endsWith('/transactions/commit')).length, 2);
      assert.equal(posts.some((path) => /\/tables\/[^/]+$/u.test(path)), false);
    }
  });
}
