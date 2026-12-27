import assert from 'node:assert/strict';
import { fork } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { Kafka } from 'kafkajs';
import { engineerToken, startLakehouse } from '../../../iceberg-catalog/test/workflows/lakehouse.mjs';
import { waitFor } from '../support/apache-kafka-cluster.mjs';

const brokers = process.env.KAFKA_BROKERS?.split(',').map((value) => value.trim()).filter(Boolean);
const namespace = ['recovery'];
const identifier = { namespace, name: 'events' };

function startWorker(config) {
  const child = fork(new URL('../support/iceberg-crash-worker.mjs', import.meta.url), [], {
    env: { ...process.env, LAKEHOUSE_TEST_CONFIG: JSON.stringify(config) },
    execArgv: [],
    stdio: ['ignore', 'pipe', 'pipe', 'ipc'],
  });
  const events = [];
  let output = '';
  child.on('message', (event) => events.push(event));
  for (const stream of [child.stdout, child.stderr]) {
    stream.on('data', (chunk) => { output = (output + chunk).slice(-32_768); });
  }
  async function waitFor(predicate, timeout = 90_000) {
    const deadline = Date.now() + timeout;
    while (Date.now() < deadline) {
      const error = events.find((event) => event.type === 'error');
      if (error || child.exitCode !== null || child.signalCode !== null) {
        throw new Error(`Recovery worker stopped: ${error?.message ?? output}`);
      }
      const result = await predicate(events);
      if (result) return result;
      await delay(100);
    }
    throw new Error(`Recovery worker timed out: ${output}`);
  }
  async function stop(signal = 'SIGTERM') {
    if (child.exitCode !== null || child.signalCode !== null) return;
    const exited = once(child, 'exit');
    child.kill(signal);
    await exited;
  }
  return { child, waitFor, stop };
}

test('replays a real Kafka batch after a process dies following an Iceberg commit', {
  skip: !brokers?.length,
  timeout: 150_000,
}, async (t) => {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  await catalog.createNamespace(namespace);
  const created = await lake.rest('POST', '/v1/namespaces/recovery/tables', {
    name: identifier.name,
    schema: {
      type: 'struct',
      'schema-id': 0,
      fields: [
        { id: 1, name: 'topic_id', required: true, type: 'string' },
        { id: 2, name: 'kafka_partition', required: true, type: 'int' },
        { id: 3, name: 'kafka_offset', required: true, type: 'long' },
        { id: 4, name: 'value', required: true, type: 'int' },
      ],
    },
    properties: { 'format-version': '2' },
  });
  assert.equal(created.status, 200);

  const id = randomUUID();
  const topic = `iceberg_recovery_${id.replaceAll('-', '')}`;
  const groupId = `iceberg-recovery-${id}`;
  const kafka = new Kafka({ clientId: 'iceberg-recovery-test', brokers });
  const admin = kafka.admin();
  // A new topic can elect its two leaders at different times. If one write
  // succeeds first, retrying both partitions must preserve the six input rows.
  const producer = kafka.producer({ idempotent: true, maxInFlightRequests: 1 });
  const config = { base: lake.base, token: engineerToken, identifier, brokers, topic, groupId, topicIdentity: id };
  let worker;
  let createdTopic = false;
  await admin.connect();
  await producer.connect();
  try {
    createdTopic = await admin.createTopics({
      waitForLeaders: false,
      topics: [{ topic, numPartitions: 2, replicationFactor: 1 }],
    });
    assert.equal(createdTopic, true);
    await waitFor('both recovery topic partitions to have leaders', async () => {
      const partitions = (await admin.fetchTopicMetadata({ topics: [topic] }))
        .topics[0]?.partitions;
      return partitions?.length === 2 && partitions.every(({ leader }) => leader >= 0);
    });
    await producer.send({
      topic,
      messages: Array.from({ length: 6 }, (_, value) => ({
        partition: value % 2,
        value: JSON.stringify({ value }),
      })),
    });

    const initial = await admin.fetchTopicOffsets(topic);
    assert.deepEqual(initial.map(({ high }) => high), ['3', '3']);

    worker = startWorker({ ...config, crashAfterCommit: true });
    const committed = await worker.waitFor((events) => events.find((event) => event.type === 'iceberg-committed'));
    assert.ok(committed.insertedRows > 0);
    const [[before]] = await lake.rows('SELECT COUNT(*) FROM events', { namespace });
    assert.ok(before > 0n);
    const beforeOffsets = await admin.fetchOffsets({ groupId, topics: [topic] });
    assert.ok((beforeOffsets[0]?.partitions ?? []).every(({ offset }) => offset === '-1'));
    await worker.stop('SIGKILL');

    // Give each partition another record so both can commit their recovered
    // positions to Kafka after the restart.
    await producer.send({
      topic,
      messages: [6, 7].map((value) => ({ partition: value % 2, value: JSON.stringify({ value }) })),
    });
    worker = startWorker({ ...config, crashAfterCommit: false });
    await worker.waitFor(async () => {
      const offsets = await admin.fetchOffsets({ groupId, topics: [topic] });
      const partitions = offsets[0]?.partitions ?? [];
      return partitions.length === 2 && partitions.every(({ offset }) => offset === '4');
    });
    const [[count, distinct]] = await lake.rows(
      'SELECT COUNT(*), COUNT(DISTINCT topic_id, kafka_partition, kafka_offset) FROM events',
      { namespace },
    );
    assert.equal(count, 8n);
    assert.equal(distinct, 8n);
    const rows = await lake.rows('SELECT value FROM events ORDER BY value', { namespace });
    assert.deepEqual(rows.map(([value]) => value), [0, 1, 2, 3, 4, 5, 6, 7]);
  } finally {
    if (worker) {
      if (worker.child.connected) worker.child.send({ type: 'stop' });
      await Promise.race([once(worker.child, 'exit').catch(() => {}), delay(2_000)]);
      await worker.stop('SIGKILL');
    }
    if (createdTopic) await admin.deleteTopics({ topics: [topic] });
    await producer.disconnect();
    await admin.disconnect();
  }
});
