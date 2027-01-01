import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { SQLiteCatalog } from '../../../iceberg-typescript/dist/entrypoints/sql.js';
import { RestCatalog } from '../../../iceberg-typescript/dist/entrypoints/rest.js';
import { createIcebergRestHandler } from '../../../iceberg-typescript/dist/entrypoints/server.js';
import { IcebergSinkAdapter, KafkaLakehouseSink } from '../../dist/index.js';

const source = { topic: 'orders', groupId: 'balance', topicIdentity: 'sale' };
const batch = [{ topic: 'orders', partition: 0, offset: 0n, value: 1n }];
const mapRecord = (record) => ({ id: record.value });

for (const count of [1, 2]) {
  for (const outage of ['persistent', 'brief']) {
    test(`lost REST reply with ${count} table(s) and a ${outage} outage`, { timeout: 15_000 }, async (t) => {
      const root = await mkdtemp(join(tmpdir(), 'kafka-receipt-'));
      const catalog = await SQLiteCatalog.open(join(root, 'catalog.db'), { warehouse: join(root, 'warehouse') });
      t.after(async () => {
        catalog.close();
        await rm(root, { recursive: true, force: true });
      });
      const tables = ['orders', 'ledger'].slice(0, count).map((name) => ({
        name, identifier: { namespace: ['stream'], name }, mapRecord,
      }));
      await catalog.createNamespace(['stream']);
      for (const { identifier } of tables) {
        await catalog.createTable(identifier, {
          type: 'struct', 'schema-id': 0, fields: [{ id: 1, name: 'id', type: 'long', required: true }],
        }, { formatVersion: 2 });
      }
      const handler = createIcebergRestHandler(catalog, { allowUnauthenticated: true });
      let commits = 0;
      let restored = false;
      const probes = [];
      const client = await RestCatalog.connect('http://localhost', {
        allowLocalFileIO: true,
        async fetch(input, init) {
          const request = new Request(input, init);
          if (request.method === 'POST') {
            const response = await handler(request);
            assert.ok(response.ok);
            commits++;
            throw new Error('lost commit response');
          }
          if (commits && !restored) {
            probes.push(request.signal);
            if (outage === 'persistent') { return new Response(null, { status: 503 }); }
            if (probes.length <= count) {
              return new Response(null, { status: 503, headers: { 'Retry-After': '0' } });
            }
          }
          return handler(request);
        },
      });
      const options = { verificationTimeoutMs: outage === 'persistent' ? 100 : 5000 };
      const writer = () => count === 2 ? KafkaLakehouseSink.atomicIceberg(source, client, tables, options)
        : new KafkaLakehouseSink(source, [{
          adapter: new IcebergSinkAdapter(client, tables[0].identifier, source, options), mapRecord,
        }]);
      if (outage === 'persistent') {
        await assert.rejects(writer().processBatch(batch), (error) => {
          assert.equal(error.statuses.size, count);
          for (const status of error.statuses.values()) {
            assert.equal(status.error.icebergCode, 'COMMIT_STATE_UNKNOWN');
            assert.equal(status.confirmed, false);
          }
          return true;
        });
        assert.equal(probes.length, count);
      } else {
        const recovered = await writer().processBatch(batch);
        assert.equal(recovered.safeOffsets.get(0), 1n);
        assert.equal(probes.length, count * 2);
      }
      restored = true;
      const replay = await writer().processBatch(batch);
      assert.equal(replay.safeOffsets.get(0), 1n);
      assert.equal(commits, 1);
      for (const { identifier } of tables) {
        const table = await catalog.loadTable(identifier);
        assert.deepEqual(await Array.fromAsync(table.scan()), [{ id: 1n }]);
      }
    });
  }
}
