import assert from 'node:assert/strict';
import test from 'node:test';
import { kafkaJsOffsetBounds } from '../../dist/index.js';

const brokers = process.env.KAFKA_BROKERS?.split(',').map((value) => value.trim()).filter(Boolean);
const topic = process.env.KAFKA_TOPIC;

test('read Kafka topic partition bounds through KafkaJS Admin', {
  skip: !brokers?.length || !topic,
}, async (t) => {
  const { Kafka } = await import('kafkajs');
  const kafka = new Kafka({
    clientId: 'lakehouse-kafka-ts-broker-check',
    brokers,
  });
  const admin = kafka.admin();
  await admin.connect();
  t.after(() => admin.disconnect());
  const bounds = await kafkaJsOffsetBounds(admin)(topic);
  assert.ok(bounds.length > 0, `Kafka topic ${topic} has partitions`);
  assert.ok(bounds.every(({ low, high }) => low >= 0n && high >= low));
});
