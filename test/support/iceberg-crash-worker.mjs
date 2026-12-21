import { Kafka } from 'kafkajs';
import { RestCatalog } from 'iceberg-typescript/rest';
import { IcebergSinkAdapter, KafkaLakehouseSink, kafkaJsOffsetBounds, runKafkaJsSink } from '../../dist/index.js';

const config = JSON.parse(process.env.LAKEHOUSE_TEST_CONFIG);
const source = { topic: config.topic, groupId: config.groupId, topicIdentity: config.topicIdentity };
const catalog = await RestCatalog.connect(config.base, { token: config.token, allowLocalFileIO: true });
const adapter = new IcebergSinkAdapter(catalog, config.identifier, source);
const writeBatch = adapter.writeBatch.bind(adapter);
adapter.writeBatch = async (...args) => {
  const result = await writeBatch(...args);
  if (config.crashAfterCommit && result.insertedRows > 0) {
    process.send({ type: 'iceberg-committed', insertedRows: result.insertedRows });
    await new Promise(() => {});
  }
  return result;
};

const kafka = new Kafka({ clientId: 'iceberg-recovery-worker', brokers: config.brokers });
const admin = kafka.admin();
const consumer = kafka.consumer({ groupId: config.groupId, sessionTimeout: 6_000, heartbeatInterval: 1_000 });
const controller = new AbortController();
process.on('message', (message) => {
  if (message?.type === 'stop') controller.abort();
});

try {
  await admin.connect();
  const sink = new KafkaLakehouseSink(source, [{
    adapter,
    mapRecord: (record) => ({
      topic_id: config.topicIdentity,
      kafka_partition: record.partition,
      kafka_offset: BigInt(record.offset),
      value: JSON.parse(Buffer.from(record.value).toString('utf8')).value,
    }),
  }], { writerEpoch: 1n });
  await runKafkaJsSink(consumer, sink, {
    signal: controller.signal,
    maxBatchWaitMs: 0,
    fetchOffsetBounds: kafkaJsOffsetBounds(admin),
  });
} catch (error) {
  process.send?.({ type: 'error', message: error.stack ?? String(error) });
  process.exitCode = 1;
} finally {
  await admin.disconnect();
  process.disconnect?.();
}
