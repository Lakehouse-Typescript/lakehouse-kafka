import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { DeltaTable } from 'delta-typescript';
import { createSQLiteCatalogServer, bearerToken } from 'iceberg-catalog';
import { RestCatalog } from 'iceberg-typescript/rest';
import { defineSchema, required } from 'iceberg-typescript';
import { Kafka } from 'kafkajs';
import { KafkaClient } from 'kafka-platform/client';
import {
  DeltaSinkAdapter,
  IcebergSinkAdapter,
  KafkaLakehouseSink,
  kafkaJsOffsetBounds,
  runKafkaClientSink,
} from 'lakehouse-kafka';

const brokers = process.env.KAFKA_BROKERS?.split(',').map((broker) => broker.trim()).filter(Boolean);
assert.ok(brokers?.length, 'KAFKA_BROKERS must contain at least one broker');

const id = randomUUID().replaceAll('-', '');
const topic = `published-consumer-${id}`;
const groupId = `published-consumer-${id}`;
const namespace = ['published_consumer'];
const identifier = { namespace, name: 'orders' };
const source = { topic, groupId, topicIdentity: `published-${id}` };
const count = 12;
const token = 'lakehouse-published-consumer-ci-token-0123456789';
const icebergSchema = defineSchema([
  required('topic_id', 'string'),
  required('kafka_partition', 'int'),
  required('kafka_offset', 'long'),
  required('order_id', 'long'),
  required('amount', 'decimal(12,2)'),
]);
const deltaSchema = {
  type: 'struct',
  fields: [
    { name: 'topic_id', type: 'string', nullable: false, metadata: {} },
    { name: 'kafka_partition', type: 'integer', nullable: false, metadata: {} },
    { name: 'kafka_offset', type: 'long', nullable: false, metadata: {} },
    { name: 'order_id', type: 'long', nullable: false, metadata: {} },
    { name: 'cents', type: 'long', nullable: false, metadata: {} },
  ],
};

function payload(record) {
  if (record.value === null) throw new Error('Order record has no value');
  const text = typeof record.value === 'string'
    ? record.value
    : Buffer.from(record.value).toString('utf8');
  return JSON.parse(text);
}

function amount(cents) {
  const value = BigInt(cents);
  return `${value / 100n}.${String(value % 100n).padStart(2, '0')}`;
}

async function waitForCommittedOffsets(admin) {
  const deadline = Date.now() + 30_000;
  while (Date.now() < deadline) {
    try {
      const topics = await admin.fetchOffsets({ groupId, topics: [topic] });
      const partitions = topics.find((entry) => entry.topic === topic)?.partitions ?? [];
      if (partitions.length === 1 && partitions[0].partition === 0 &&
        partitions[0].offset !== '-1' && BigInt(partitions[0].offset) >= BigInt(count)) {
        return;
      }
    } catch (error) {
      if (typeof error !== 'object' || error === null ||
        !('retriable' in error) || error.retriable !== true) {
        throw error;
      }
    }
    await delay(100);
  }
  throw new Error(`Kafka consumer group ${groupId} did not commit ${count} offsets`);
}

const server = await createSQLiteCatalogServer({
  database: join(process.cwd(), 'catalog.sqlite'),
  warehouse: join(process.cwd(), 'warehouse'),
  authenticate: bearerToken(token),
  sql: { writeEnabled: true },
  logger: () => {},
});
let catalog;
let consumerClient;
let controller;
let run;
let kafka;
let admin;
let producer;
let topicCreated = false;

try {
  const address = await server.listen(0, '127.0.0.1');
  catalog = await RestCatalog.connect(`http://127.0.0.1:${address.port}`, {
    token,
    allowLocalFileIO: true,
  });
  await catalog.createNamespace(namespace, { owner: 'published-consumer-ci' });
  await catalog.createTable(identifier, icebergSchema);
  const deltaTable = await DeltaTable.create(join(process.cwd(), 'delta', 'orders'), deltaSchema);

  kafka = new Kafka({ clientId: `published-consumer-${id}`, brokers });
  admin = kafka.admin();
  producer = kafka.producer();
  await admin.connect();
  await producer.connect();
  topicCreated = await admin.createTopics({
    waitForLeaders: true,
    topics: [{ topic, numPartitions: 1, replicationFactor: 1 }],
  });
  assert.equal(topicCreated, true, 'Kafka topic was not created');
  await producer.send({
    topic,
    messages: Array.from({ length: count }, (_, index) => ({
      key: `order-${index + 1}`,
      value: JSON.stringify({ orderId: index + 1, cents: (index + 1) * 125 }),
    })),
  });

  const sink = new KafkaLakehouseSink(source, [
    {
      adapter: new IcebergSinkAdapter(catalog, identifier, source),
      mapRecord: (record) => {
        const order = payload(record);
        return {
          topic_id: source.topicIdentity,
          kafka_partition: record.partition,
          kafka_offset: BigInt(record.offset),
          order_id: BigInt(order.orderId),
          amount: amount(order.cents),
        };
      },
    },
    {
      adapter: new DeltaSinkAdapter(deltaTable, source),
      mapRecord: (record) => {
        const order = payload(record);
        return {
          topic_id: source.topicIdentity,
          kafka_partition: record.partition,
          kafka_offset: BigInt(record.offset),
          order_id: BigInt(order.orderId),
          cents: BigInt(order.cents),
        };
      },
    },
  ], { writerEpoch: 1n });

  consumerClient = new KafkaClient({ clientId: `published-sink-${id}`, brokers });
  controller = new AbortController();
  run = runKafkaClientSink(consumerClient, sink, {
    signal: controller.signal,
    maxBatchWaitMs: 0,
    fetchOffsetBounds: kafkaJsOffsetBounds(admin),
  });
  await waitForCommittedOffsets(admin);
  controller.abort();
  await run;

  const icebergRows = await Array.fromAsync((await catalog.loadTable(identifier)).scan());
  const deltaRows = await Array.fromAsync((await deltaTable.latest()).scan());
  assert.equal(icebergRows.length, count);
  assert.equal(deltaRows.length, count);
  assert.equal(new Set(icebergRows.map(({ kafka_offset }) => String(kafka_offset))).size, count);
  assert.equal(new Set(deltaRows.map(({ kafka_offset }) => String(kafka_offset))).size, count);
  console.log(`Published consumer workflow wrote ${count} rows to Iceberg and Delta`);
} finally {
  controller?.abort();
  if (run) await run.catch(() => {});
  consumerClient?.disconnect();
  if (producer) await producer.disconnect().catch(() => {});
  if (admin) {
    if (topicCreated) await admin.deleteTopics({ topics: [topic] }).catch(() => {});
    await admin.disconnect().catch(() => {});
  }
  await server.close();
}
