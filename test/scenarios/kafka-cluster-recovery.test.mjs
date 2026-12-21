import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { RestCatalog } from 'iceberg-typescript/rest';
import { KafkaClient } from 'kafka-platform/client';
import { Kafka, logLevel } from 'kafkajs';
import {
  IcebergSinkAdapter, KafkaLakehouseSink, kafkaJsOffsetBounds, runKafkaClientSink, runKafkaJsSink,
} from '../../dist/index.js';
import { engineerToken, startLakehouse } from '../../../iceberg-catalog/test/workflows/lakehouse.mjs';
import { startKafkaCluster, waitFor } from '../support/apache-kafka-cluster.mjs';

const home = process.env.KAFKA_HOME;
const identifier = { namespace: ['cluster_recovery'], name: 'events' };
const schema = {
  type: 'struct', 'schema-id': 0,
  fields: [
    { id: 1, name: 'topic_id', required: true, type: 'string' },
    { id: 2, name: 'partition_id', required: true, type: 'int' },
    { id: 3, name: 'offset_id', required: true, type: 'long' },
    { id: 4, name: 'value', required: true, type: 'string' },
  ],
};

function messages(prefix) {
  return [0, 1, 2].map((partition) => ({ partition, value: `${prefix}-${partition}` }));
}

test('rebalances, restarts a broker and consumes committed transactions', {
  skip: !home,
  timeout: 360_000,
}, async (t) => {
  const cluster = await startKafkaCluster(t, home);
  const lake = await startLakehouse(t);
  const catalog = await RestCatalog.connect(lake.base, {
    token: engineerToken, allowLocalFileIO: true,
  });
  await catalog.createNamespace(identifier.namespace);
  await catalog.createTable(identifier, schema);

  const id = randomUUID().replaceAll('-', '');
  const topic = `lakehouse_cluster_${id}`;
  const groupId = `lakehouse_cluster_${id}`;
  const source = { topic, groupId, topicIdentity: id };
  const kafka = new Kafka({
    clientId: `lakehouse-cluster-${id}`, brokers: cluster.brokers,
    logLevel: logLevel.NOTHING,
    retry: { retries: 12, initialRetryTime: 100, maxRetryTime: 2_000 },
  });
  const admin = kafka.admin();
  const producer = kafka.producer();
  const transactional = kafka.producer({
    transactionalId: `lakehouse-txn-${id}`, idempotent: true, maxInFlightRequests: 1,
  });
  const nativeClient = new KafkaClient({ clientId: `lakehouse-native-${id}`, brokers: cluster.brokers });
  const workers = [];
  let openTransaction;
  let stoppedBroker;
  let stage = 'creating the topic';

  function createSink() {
    const adapter = new IcebergSinkAdapter(catalog, identifier, source, { conflictRetries: 12 });
    return new KafkaLakehouseSink(source, [{
      adapter,
      mapRecord: (record) => ({
        topic_id: id,
        partition_id: record.partition,
        offset_id: BigInt(record.offset),
        value: Buffer.from(record.value).toString('utf8'),
      }),
    }], { writerEpoch: 1n });
  }

  async function startWorker() {
    const consumer = kafka.consumer({
      groupId, readUncommitted: false, sessionTimeout: 10_000, heartbeatInterval: 1_000,
    });
    const worker = { controller: new AbortController(), assignments: [] };
    consumer.on(consumer.events.GROUP_JOIN, ({ payload }) => {
      worker.assignments.push(payload.memberAssignment[topic] ?? []);
    });
    const sink = createSink();
    worker.run = runKafkaJsSink(consumer, sink, {
      signal: worker.controller.signal, maxBatchWaitMs: 0,
      fetchOffsetBounds: kafkaJsOffsetBounds(admin),
    }).catch((error) => { worker.error = error; });
    workers.push(worker);
    return worker;
  }

  function startNativeWorker() {
    const worker = { controller: new AbortController() };
    worker.run = runKafkaClientSink(nativeClient, createSink(), {
      signal: worker.controller.signal, maxBatchWaitMs: 0,
      fetchOffsetBounds: kafkaJsOffsetBounds(admin),
      consumerOptions: { groupProtocol: 'classic', isolationLevel: 'read_committed' },
    }).catch((error) => { worker.error = error; });
    workers.push(worker);
    return worker;
  }

  async function rows() {
    const table = await catalog.loadTable(identifier);
    return Array.fromAsync(table.scan());
  }

  async function waitForValues(expected) {
    return waitFor('Iceberg rows ' + expected.join(', '), async () => {
      const current = await rows();
      return expected.every((value) => current.some((row) => row.value === value)) && current;
    });
  }

  async function transaction(prefix, commit) {
    openTransaction = await transactional.transaction();
    await openTransaction.send({ topic, messages: messages(prefix) });
    if (commit) await openTransaction.commit();
    else await openTransaction.abort();
    openTransaction = undefined;
  }

  try {
    await admin.connect();
    await producer.connect();
    await transactional.connect();
    await admin.createTopics({
      waitForLeaders: false,
      topics: [{ topic, numPartitions: 3, replicationFactor: 3 }],
    });
    const metadata = async () => (await admin.fetchTopicMetadata({ topics: [topic] }))
      .topics[0].partitions;
    await waitFor('all topic replicas', async () => {
      const partitions = await metadata();
      return partitions.length === 3 && partitions.every(({ isr }) => isr.length === 3);
    });

    stage = 'checking transaction visibility';
    await transaction('aborted', false);
    await transaction('committed', true);
    await producer.send({ topic, messages: messages('plain') });
    const first = await startWorker();
    const expected = ['committed', 'plain'].flatMap((prefix) =>
      messages(prefix).map(({ value }) => value));
    await waitForValues(expected);

    openTransaction = await transactional.transaction();
    await openTransaction.send({ topic, messages: [{ partition: 0, value: 'pending' }] });
    await producer.send({ topic, messages: [{ partition: 0, value: 'after-pending' }] });
    await delay(2_500);
    const whileOpen = await rows();
    assert.ok(whileOpen.every(({ value }) => value !== 'pending' && value !== 'after-pending'));
    await openTransaction.abort();
    openTransaction = undefined;
    expected.push('after-pending');
    await waitForValues(expected);

    stage = 'rebalancing partitions';
    const second = await startWorker();
    await waitFor('a three-partition rebalance', () => {
      const left = first.assignments.at(-1) ?? [];
      const right = second.assignments.at(-1) ?? [];
      return first.assignments.length >= 2 && left.length > 0 && right.length > 0 &&
        left.length + right.length === 3 && new Set([...left, ...right]).size === 3;
    });
    await transaction('rebalanced', true);
    expected.push(...messages('rebalanced').map(({ value }) => value));
    await waitForValues(expected);

    stage = 'failing over the partition leader';
    const leader = (await metadata())[0].leader;
    assert.ok(leader > 0);
    stoppedBroker = leader;
    await cluster.stopBroker(leader, 'SIGKILL');
    await waitFor('partition leader failover', async () => {
      const partition = (await metadata()).find(({ partitionId }) => partitionId === 0);
      return partition && partition.leader > 0 && partition.leader !== leader;
    });
    await transaction('failover', true);
    expected.push(...messages('failover').map(({ value }) => value));
    await waitForValues(expected);

    stage = 'restarting the broker';
    cluster.startBroker(leader);
    stoppedBroker = undefined;
    await waitFor('the restarted broker to rejoin every replica set', async () =>
      (await metadata()).every(({ isr }) => isr.length === 3), 120_000);
    second.controller.abort();
    await second.run;
    await waitFor('the remaining consumer to own all partitions', () =>
      first.assignments.at(-1)?.length === 3);
    await transaction('restarted', true);
    expected.push(...messages('restarted').map(({ value }) => value));
    await waitForValues(expected);

    stage = 'checking Kafka Platform transaction visibility';
    first.controller.abort();
    await first.run;
    startNativeWorker();
    await transaction('native-aborted', false);
    await transaction('native-committed', true);
    expected.push(...messages('native-committed').map(({ value }) => value));
    const result = await waitForValues(expected);
    assert.deepEqual(result.map(({ value }) => value).sort(), expected.toSorted());
    const positions = result.map((row) => `${row.topic_id}/${row.partition_id}/${row.offset_id}`);
    assert.equal(new Set(positions).size, result.length);
    assert.ok(workers.every((worker) => !worker.error), workers.find((worker) => worker.error)?.error);
  } catch (error) {
    t.diagnostic(`Failure while ${stage}`);
    for (const worker of workers) {
      if (worker.error) t.diagnostic(worker.error.stack ?? String(worker.error));
    }
    t.diagnostic(cluster.diagnostics());
    throw error;
  } finally {
    if (stoppedBroker !== undefined) cluster.startBroker(stoppedBroker);
    if (openTransaction) await openTransaction.abort().catch(() => {});
    for (const worker of workers) worker.controller.abort();
    await Promise.allSettled(workers.map(({ run }) => run));
    nativeClient.disconnect();
    await transactional.disconnect().catch(() => {});
    await producer.disconnect().catch(() => {});
    await admin.disconnect().catch(() => {});
  }
});
