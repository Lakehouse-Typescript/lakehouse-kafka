import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { SQLiteCatalog } from '../../../iceberg-typescript/dist/entrypoints/sql.js';
import { IcebergSinkAdapter, KafkaLakehouseSink } from '../../dist/index.js';

const source = { topic: 'orders', topicIdentity: 'sale', groupId: 'balance' };
const identifier = { namespace: ['stream'], name: 'orders' };
const record = (offset, partition = 0) => ({ topic: source.topic, partition, offset, value: offset + partition * 100 });
const row = (r) => ({ id: r.value });

test('an unfinished partition cannot be skipped by a competing coordinator or a later batch', async (t) => {
  const root = await mkdtemp(join(tmpdir(), 'kafka-order-'));
  const open = () => SQLiteCatalog.open(join(root, 'catalog.db'), { warehouse: join(root, 'warehouse') });
  let catalog = await open();
  t.after(async () => { catalog.close(); await rm(root, { force: true, recursive: true }); });
  await catalog.createNamespace(identifier.namespace);
  await catalog.createTable(identifier, {
    type: 'struct', 'schema-id': 0, fields: [{ id: 1, name: 'id', type: 'int', required: true }],
  }, { formatVersion: 2 });
  const sink = (mapRecord = row, epoch = 5n) => new KafkaLakehouseSink(source, [{
    adapter: new IcebergSinkAdapter(catalog, identifier, source), mapRecord,
  }], epoch);
  const started = Promise.withResolvers(), resume = Promise.withResolvers();
  const writer = sink(async (r) => {
    if (r.offset === 1) { started.resolve(); await resume.promise; }
    return row(r);
  });
  await writer.processBatch([record(0)]);
  const controller = new AbortController();
  const pending = writer.processBatch([record(1)], { signal: controller.signal });
  await started.promise;
  await assert.rejects(writer.processBatch([record(2)]), { code: 'PARTITION_BUSY' });
  await assert.rejects(sink().processBatch([record(2)]), { code: 'OFFSET_GAP' });
  await writer.processBatch([record(0, 1)]);
  controller.abort();
  await assert.rejects(pending, { name: 'AbortError' });
  resume.resolve();
  const failing = sink(() => { throw Error('unavailable mapper'); });
  await assert.rejects(failing.processBatch([record(1)]), { code: 'SINK_COMMIT_FAILED' });
  await assert.rejects(failing.processBatch([record(2)]), { code: 'OFFSET_GAP' });
  await assert.rejects(writer.processBatch([record(2)]), { code: 'OFFSET_GAP' });
  await assert.rejects(sink().processBatch([record(1), record(3)]), { code: 'OFFSET_GAP' });
  await assert.rejects(sink().processBatch([record(3)], { readFrom: new Map([[0, 3n]]) }), { code: 'OFFSET_GAP' });
  const result = await writer.processBatch([record(2), record(1)]);
  assert.equal(result.safeOffsets.get(0), 3n);
  catalog.close();
  catalog = await open();
  const replay = await sink().processBatch([record(0), record(1), record(2)]);
  assert.equal(replay.statuses.get('iceberg').insertedRows, 0);
  await assert.rejects(sink().processBatch([record(4)]), { code: 'OFFSET_GAP' });
  await sink().processBatch([record(4)], { readFrom: new Map([[0, 3n]]) });
  const actual = await Array.fromAsync((await catalog.loadTable(identifier)).scan());
  assert.deepEqual(actual.map((r) => r.id).sort((a, b) => a - b), [0, 1, 2, 4, 100]);
});
