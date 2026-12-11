import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { KafkaClient } from 'kafka-platform/client';
import {
  KafkaLakehouseSink,
  kafkaJsOffsetBounds,
  runKafkaClientSink,
  runKafkaJsSink,
} from '../../dist/index.js';

const brokers = process.env.KAFKA_BROKERS?.split(',').map((value) => value.trim()).filter(Boolean);

async function waitForGroupOffsets(admin, groupId, topic, targets) {
  const deadline = Date.now() + 30_000;
  let lastRetriableError;
  while (Date.now() < deadline) {
    try {
      const topics = await admin.fetchOffsets({ groupId, topics: [topic] });
      const partitions = topics.find((entry) => entry.topic === topic)?.partitions ?? [];
      if (partitions.length === targets.size && partitions.every(({ partition, offset }) =>
        targets.has(partition) && offset !== '-1' && BigInt(offset) >= targets.get(partition))) {
        return partitions;
      }
    } catch (error) {
      if (typeof error !== 'object' || error === null ||
        !('retriable' in error) || error.retriable !== true) {
        throw error;
      }
      lastRetriableError = error;
    }
    await new Promise((resolve) => setTimeout(resolve, 100));
  }
  throw new Error(
    `Kafka group ${groupId} did not commit all offsets for ${topic}`,
    { cause: lastRetriableError },
  );
}

function integrationSink(source, offsets, storedRows) {
  const adapter = {
    name: 'integration-memory',
    async checkpoint() {
      return {
        sink: this.name,
        topicIdentity: source.topicIdentity,
        nextOffsets: new Map(offsets),
        writerEpoch: 1n,
        initialized: true,
      };
    },
    async writeBatch(records, rows) {
      for (let index = 0; index < records.length; index += 1) {
        const record = records[index];
        const next = BigInt(record.offset) + 1n;
        if (next > (offsets.get(record.partition) ?? 0n)) {
          offsets.set(record.partition, next);
          storedRows.push(rows[index]);
        }
      }
      return {
        checkpoint: await this.checkpoint(),
        insertedRows: records.length,
        commitId: `integration-${storedRows.length}`,
      };
    },
  };
  return new KafkaLakehouseSink(source, [{
    adapter,
    mapRecord: (record) => ({
      partition: record.partition,
      offset: BigInt(record.offset),
      value: Buffer.from(record.value).toString('utf8'),
    }),
  }], { writerEpoch: 1n });
}

test('KafkaJS runner writes records and commits matching lakehouse and group offsets', {
  skip: !brokers?.length,
}, async () => {
  const { Kafka } = await import('kafkajs');
  const kafka = new Kafka({
    clientId: `lakehouse-kafka-${randomUUID()}`,
    brokers,
  });
  const admin = kafka.admin();
  const producer = kafka.producer();
  const topic = `lakehouse_kafka_ts_${randomUUID().replaceAll('-', '')}`;
  const groupId = `lakehouse-kafka-${randomUUID()}`;
  const partitionCount = 2;
  const targetOffsets = new Map([[0, 3n], [1, 3n]]);
  const source = {
    topic,
    groupId,
    topicIdentity: `integration-${randomUUID()}`,
  };
  const offsets = new Map();
  const storedRows = [];
  let consumer;
  let controller;
  let run;
  let topicCreated = false;

  await admin.connect();
  await producer.connect();
  try {
    topicCreated = await admin.createTopics({
      waitForLeaders: true,
      topics: [{ topic, numPartitions: partitionCount, replicationFactor: 1 }],
    });
    assert.equal(topicCreated, true);

    await producer.send({
      topic,
      messages: Array.from({ length: 6 }, (_, index) => ({
        partition: index % partitionCount,
        key: `key-${index}`,
        value: JSON.stringify({ index }),
      })),
    });

    const sink = integrationSink(source, offsets, storedRows);

    consumer = kafka.consumer({ groupId, readUncommitted: false });
    controller = new AbortController();
    run = runKafkaJsSink(consumer, sink, {
      signal: controller.signal,
      maxBatchWaitMs: 0,
      fetchOffsetBounds: kafkaJsOffsetBounds(admin),
    });

    const committed = await waitForGroupOffsets(admin, groupId, topic, targetOffsets);
    assert.deepEqual(new Map(committed.map(({ partition, offset }) => [partition, BigInt(offset)])),
      targetOffsets);
    assert.deepEqual(offsets, targetOffsets);
    assert.equal(storedRows.length, 6);
    assert.deepEqual([...new Set(storedRows.map(({ offset }) => offset.toString()))],
      ['0', '1', '2']);

    controller.abort();
    await run;
  } finally {
    controller?.abort();
    if (run) await run.catch(() => {});
    if (topicCreated) await admin.deleteTopics({ topics: [topic] });
    await producer.disconnect();
    await admin.disconnect();
  }
});

test('Kafka Platform runner writes records and commits matching lakehouse and group offsets', {
  skip: !brokers?.length,
}, async () => {
  const { Kafka } = await import('kafkajs');
  const clientId = `lakehouse-kafka-${randomUUID()}`;
  const kafka = new Kafka({ clientId, brokers });
  const client = new KafkaClient({ clientId, brokers });
  const admin = kafka.admin();
  const producer = kafka.producer();
  const topic = `lakehouse_kafka_ts_${randomUUID().replaceAll('-', '')}`;
  const groupId = `lakehouse-kafka-${randomUUID()}`;
  const partitionCount = 2;
  const targetOffsets = new Map([[0, 3n], [1, 3n]]);
  const source = {
    topic,
    groupId,
    topicIdentity: `integration-${randomUUID()}`,
  };
  const offsets = new Map();
  const storedRows = [];
  let controller;
  let run;
  let topicCreated = false;

  await admin.connect();
  await producer.connect();
  try {
    topicCreated = await admin.createTopics({
      waitForLeaders: true,
      topics: [{ topic, numPartitions: partitionCount, replicationFactor: 1 }],
    });
    assert.equal(topicCreated, true);

    await producer.send({
      topic,
      messages: Array.from({ length: 6 }, (_, index) => ({
        partition: index % partitionCount,
        key: `key-${index}`,
        value: JSON.stringify({ index }),
      })),
    });

    const sink = integrationSink(source, offsets, storedRows);
    controller = new AbortController();
    run = runKafkaClientSink(client, sink, {
      signal: controller.signal,
      maxBatchWaitMs: 0,
      fetchOffsetBounds: kafkaJsOffsetBounds(admin),
      consumerOptions: { groupProtocol: 'classic', isolationLevel: 'read_committed' },
    });

    const committed = await waitForGroupOffsets(admin, groupId, topic, targetOffsets);
    assert.deepEqual(new Map(committed.map(({ partition, offset }) => [partition, BigInt(offset)])),
      targetOffsets);
    assert.deepEqual(offsets, targetOffsets);
    assert.equal(storedRows.length, 6);
    assert.deepEqual([...new Set(storedRows.map(({ offset }) => offset.toString()))],
      ['0', '1', '2']);

    controller.abort();
    await run;
  } finally {
    controller?.abort();
    if (run) await run.catch(() => {});
    if (topicCreated) await admin.deleteTopics({ topics: [topic] });
    client.disconnect();
    await producer.disconnect();
    await admin.disconnect();
  }
});
