import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fromKafka, toKafka } from 'cloudevents-typescript';
import { DeltaTable, s } from 'delta-typescript';
import { open } from 'duckdb-typescript';
import { defineSchema, required } from 'iceberg-typescript';
import { SQLiteCatalog } from 'iceberg-typescript/catalog-sql';
import { createKafkaTestBroker } from 'kafka-platform/testing';
import { DeltaSinkAdapter, IcebergSinkAdapter, KafkaLakehouseSink } from 'lakehouse-kafka';

const source = { topic: 'orders', groupId: 'sales', topicIdentity: 'orders-v1' };
const table = { namespace: ['shop'], name: 'orders' };
const first = 9_007_199_254_740_992n;
const orders = [{ id: first, cents: 125 }, { id: first + 1n, cents: 345 }];

async function exchange(root, broker, catalog) {
  const path = join(root, 'delta');
  await catalog.createNamespace(table.namespace);
  await catalog.createTable(table, defineSchema([required('id', 'long'), required('cents', 'int')]));
  await DeltaTable.create(path, s.struct({ id: s.long(), cents: s.integer() }));

  const client = broker.client();
  const consumer = client.consumer({ groupId: source.groupId, autoOffsetReset: 'earliest' });
  try {
    await client.send({
      topic: source.topic,
      messages: orders.map(({ id, cents }, i) => ({
        partition: 0,
        ...toKafka({
          source: '/shop', type: 'shop.order', id: String(id), data: { cents },
        }, { mode: i === 0 ? 'binary' : 'structured' }),
      })),
    });
    await consumer.subscribe([source.topic]);
    const records = [];
    const signal = AbortSignal.timeout(15000);
    while (records.length < orders.length) {
      for (const record of await consumer.poll({ signal })) {
        const { topic, partition, offset } = record;
        records.push({ topic, partition, offset, value: fromKafka(record) });
      }
    }

    // Reopen both destinations before replaying the same uncommitted Kafka offsets.
    for (const replay of [false, true]) {
      const adapters = [
        new IcebergSinkAdapter(catalog, table, source),
        new DeltaSinkAdapter(await DeltaTable.open(path), source),
      ];
      const mapRecord = ({ value }) => ({ id: BigInt(value.id), cents: value.data.cents });
      const sink = new KafkaLakehouseSink(source, adapters.map(adapter => ({ adapter, mapRecord })));
      const result = await sink.processBatch(records);
      assert.equal(result.safeOffsets.get(0), 2n);
      for (const adapter of adapters) {
        assert.equal(result.statuses.get(adapter.name).insertedRows, replay ? 0 : 2);
        assert.equal((await adapter.checkpoint()).nextOffsets.get(0), 2n);
      }
    }
    await consumer.commit();
    const offsets = await client.admin.groups.fetchOffsets({ groupId: source.groupId });
    const topic = offsets.topics.find(entry => entry.name === source.topic);
    assert.equal(topic?.partitions.find(p => p.partitionIndex === 0)?.committedOffset, 2n);
  } finally {
    await consumer.close().finally(() => client.disconnectAsync());
  }

  const { metadataLocation } = await catalog.loadTable(table);
  const db = await open(':memory:');
  try {
    const rows = await db.all(`
      SELECT i.id, i.cents, d.cents AS delta_cents
      FROM iceberg_scan(?) i FULL JOIN delta_scan(?) d ON i.id = d.id
      ORDER BY i.id`, [metadataLocation, path]);
    assert.deepEqual(rows, orders.map(order => ({ ...order, delta_cents: order.cents })));
    if (process.env.REFERENCE_PYTHON) {
      const check = fileURLToPath(new URL('./check-cloud-orders.py', import.meta.url));
      execFileSync(process.env.REFERENCE_PYTHON, [check, metadataLocation, path], { stdio: 'inherit' });
    }
    console.log('Iceberg and Delta agree on two orders totaling 470 cents after replay.');
  } finally {
    await db.close();
  }
}

const root = await mkdtemp(join(tmpdir(), 'cloud-orders-'));
try {
  const catalog = await SQLiteCatalog.open(join(root, 'catalog.db'), { warehouse: join(root, 'warehouse') });
  try {
    const broker = await createKafkaTestBroker({ brokerOptions: {
      groupInitialRebalanceDelayMs: 0, offsetsTopicPartitions: 1, transactionStateTopicPartitions: 1,
    } });
    try {
      await exchange(root, broker, catalog);
    } finally {
      await broker.close();
    }
  } finally {
    catalog.close();
  }
} finally {
  await rm(root, { recursive: true, force: true });
}
