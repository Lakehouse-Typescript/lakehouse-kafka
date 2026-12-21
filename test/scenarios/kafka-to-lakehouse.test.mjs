import assert from 'node:assert/strict';
import { access } from 'node:fs/promises';
import { join } from 'node:path';
import test from 'node:test';
import {
  IcebergSinkAdapter,
  KafkaLakehouseSink,
  SinkFanoutError,
  DeltaSinkAdapter,
  runKafkaJsSink,
} from '../../dist/index.js';
import { startLakehouse } from '../../../iceberg-catalog/test/workflows/lakehouse.mjs';
import { DeterministicTopic, FakeKafkaJsConsumer } from '../support/fake-kafka.mjs';

async function loadDeltaTable() {
  for (const entry of [
    new URL('../../../delta-typescript/dist/index.js', import.meta.url),
    new URL('../../../delta%20typescript/dist/index.js', import.meta.url),
    new URL('../../../delta-lake-ts/dist/index.js', import.meta.url),
  ]) {
    try {
      await access(entry);
      return (await import(entry.href)).DeltaTable;
    } catch (error) {
      if (error?.code !== 'ENOENT') throw error;
    }
  }
  throw new Error('Build delta-typescript before running the lakehouse scenario');
}

const DeltaTable = await loadDeltaTable();

const namespace = ['stream'];
const identifier = { namespace, name: 'orders_events' };
const sql = { namespace };
const tablePath = '/v1/namespaces/stream/tables/orders_events';
const icebergSchema = {
  type: 'struct',
  'schema-id': 0,
  fields: [
    { id: 1, name: 'topic_id', required: true, type: 'string' },
    { id: 2, name: 'kafka_partition', required: true, type: 'int' },
    { id: 3, name: 'kafka_offset', required: true, type: 'long' },
    { id: 4, name: 'order_id', required: true, type: 'long' },
    { id: 5, name: 'amount', required: true, type: 'decimal(12,2)' },
  ],
};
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

function runFastKafkaJsSink(consumer, sink, options = {}) {
  return runKafkaJsSink(consumer, sink, { maxBatchWaitMs: 0, ...options });
}

function amount(cents) {
  const value = BigInt(cents);
  return `${value / 100n}.${String(value % 100n).padStart(2, '0')}`;
}

function icebergRow(record) {
  const payload = JSON.parse(Buffer.from(record.value).toString('utf8'));
  return {
    topic_id: payload.topicIdentity,
    kafka_partition: record.partition,
    kafka_offset: BigInt(record.offset),
    order_id: BigInt(payload.orderId),
    amount: amount(payload.cents),
  };
}

function deltaRow(record) {
  const payload = JSON.parse(Buffer.from(record.value).toString('utf8'));
  return {
    topic_id: payload.topicIdentity,
    kafka_partition: record.partition,
    kafka_offset: BigInt(record.offset),
    order_id: BigInt(payload.orderId),
    cents: BigInt(payload.cents),
  };
}

async function icebergCount(lake) {
  const [[count]] = await lake.rows('SELECT COUNT(*) FROM orders_events', sql);
  return count;
}

async function icebergCounts(lake) {
  const [[count, distinct]] = await lake.rows(
    'SELECT COUNT(*), COUNT(DISTINCT topic_id, kafka_partition, kafka_offset) ' +
      'FROM orders_events',
    sql,
  );
  return { count, distinct };
}

async function deltaRows(table) {
  return Array.fromAsync((await table.latest()).scan());
}

function assertDeltaUnique(rows) {
  const keys = rows.map((row) => `${row.topic_id}/${row.kafka_partition}/${row.kafka_offset}`);
  assert.equal(new Set(keys).size, rows.length, 'Delta replay produced duplicate Kafka offsets');
}

test('Kafka -> Iceberg and Delta crash recovery acceptance flow', async (t) => {
  const lake = await startLakehouse(t);
  const catalog = await lake.connect();
  const topic = new DeterministicTopic('orders', 'orders-incarnation-1', 2);
  const source = {
    topic: 'orders',
    groupId: 'orders-bronze-v1',
    topicIdentity: () => topic.identity,
  };
  await catalog.createNamespace(namespace, { owner: 'streaming-platform' });
  const created = await lake.rest('POST', tablePath.slice(0, tablePath.lastIndexOf('/')), {
    name: identifier.name,
    schema: icebergSchema,
    'partition-spec': {
      'spec-id': 0,
      fields: [{ 'source-id': 2, 'field-id': 1000, name: 'kafka_partition', transform: 'identity' }],
    },
    properties: { 'format-version': '2' },
  });
  assert.equal(created.status, 200);
  let deltaTable = await DeltaTable.create(
    join(lake.directory, 'bronze', 'orders'),
    deltaSchema,
    { changeDataFeed: true },
  );
  let groupOffsets = [0n, 0n];

  const icebergAdapter = async (options = {}) => new IcebergSinkAdapter(
    options.catalog ?? catalog,
    identifier,
    source,
    options,
  );
  const deltaAdapter = (options = {}) => new DeltaSinkAdapter(
    deltaTable,
    source,
    options,
  );
  const coordinator = async ({ epoch, icebergOptions = {}, deltaOptions = {}, icebergOnly = false } = {}) => {
    const iceberg = await icebergAdapter(icebergOptions);
    const bindings = [{ adapter: iceberg, mapRecord: icebergRow }];
    if (!icebergOnly) {
      bindings.push({ adapter: deltaAdapter(deltaOptions), mapRecord: deltaRow });
    }
    return new KafkaLakehouseSink(source, bindings, BigInt(epoch ?? 1));
  };
  const consume = async (sink, records = topic.records, options = {}) => {
    const consumer = new FakeKafkaJsConsumer(topic, records, groupOffsets, options);
    await runFastKafkaJsSink(consumer, sink, options.runner ?? {});
    groupOffsets = consumer.groupOffsets;
    return consumer;
  };

  await t.test('commit offset maps and the first records in both formats', async () => {
    topic.produce(12);
    const sink = await coordinator({ epoch: 1 });
    const consumer = await consume(sink);
    assert.deepEqual(groupOffsets, [6n, 6n]);
    assert.deepEqual(await icebergCounts(lake), { count: 12n, distinct: 12n });
    const rows = await deltaRows(deltaTable);
    assert.equal(rows.length, 12);
    assertDeltaUnique(rows);
    assert.equal(rows[0].cents, 137n);
    const checkpoints = await sink.checkpoints();
    assert.equal(checkpoints.get('iceberg').nextOffsets.get(0), 6n);
    assert.equal(checkpoints.get('delta').nextOffsets.get(1), 6n);
    assert.equal(consumer.commitCalls.length, 2);
  });

  await t.test('leave an Iceberg orphan when publish fails and replay the Delta-ahead batch', async () => {
    const before = groupOffsets.map(String);
    const pending = topic.produce(8);
    let failOnce = true;
    const failingFetch = async (input, init) => {
      if (failOnce && init?.method === 'POST' && new URL(input).pathname === tablePath) {
        failOnce = false;
        throw new TypeError('simulated catalog connection loss before publish');
      }
      return fetch(input, init);
    };
    const broken = await coordinator({
      epoch: 2,
      icebergOptions: { catalog: await lake.connect({ fetch: failingFetch }) },
    });
    const brokenConsumer = new FakeKafkaJsConsumer(topic, topic.records, groupOffsets);
    await assert.rejects(runFastKafkaJsSink(brokenConsumer, broken),
      (error) => error instanceof SinkFanoutError);
    assert.deepEqual(brokenConsumer.groupOffsets.map(String), before);
    assert.equal(broken.statuses.get('delta').confirmed, true);
    assert.equal(broken.statuses.get('iceberg').confirmed, false);
    assert.equal(await icebergCount(lake), 12n);
    assert.equal((await deltaRows(deltaTable)).length, 16);

    const retry = await coordinator({ epoch: 2 });
    await consume(retry, topic.records);
    assert.deepEqual(await icebergCounts(lake), { count: 20n, distinct: 20n });
    const rows = await deltaRows(deltaTable);
    assert.equal(rows.length, 20);
    assertDeltaUnique(rows);
    assert.equal(pending.length, 8);
  });

  await t.test('recover a catalog commit after Kafka group offset commit fails', async () => {
    const pending = topic.produce(6);
    const sink = await coordinator({ epoch: 3 });
    const oldGroupOffsets = [...groupOffsets];
    const failedConsumer = new FakeKafkaJsConsumer(topic, topic.records, groupOffsets, { failCommit: true });
    await assert.rejects(runFastKafkaJsSink(failedConsumer, sink), /group offset commit failure/u);
    assert.deepEqual(failedConsumer.groupOffsets, oldGroupOffsets);
    assert.equal(await icebergCount(lake), 23n);
    assert.equal((await deltaRows(deltaTable)).length, 23);

    const replay = await coordinator({ epoch: 3 });
    await consume(replay, topic.records);
    assert.deepEqual(await icebergCounts(lake), { count: 26n, distinct: 26n });
    assertDeltaUnique(await deltaRows(deltaTable));
    assert.equal(pending.length, 6);
  });

  await t.test('find the source checkpoint behind a maintenance snapshot', async () => {
    await lake.execute(
      "CALL system.rewrite_data_files(table => 'stream.orders_events', rewrite_all => TRUE)",
      sql,
    );
    await lake.execute(
      "CALL system.expire_snapshots(table => 'stream.orders_events', retain_last => 1)",
      sql,
    );
    const sink = await coordinator({ epoch: 4 });
    assert.equal((await sink.checkpoints()).get('iceberg').nextOffsets.get(0), 13n);
    topic.produce(4);
    const consumer = await consume(sink, topic.records);
    assert.equal(consumer.seekCalls.length, 2);
    assert.deepEqual(await icebergCounts(lake), { count: 30n, distinct: 30n });
    assert.equal((await deltaRows(deltaTable)).length, 30);
    assertDeltaUnique(await deltaRows(deltaTable));
  });

  await t.test('fence a zombie writer after the successor commits', async () => {
    const pending = topic.produce(4);
    const zombie = await coordinator({ epoch: 3 });
    const successor = await coordinator({ epoch: 5 });
    await consume(successor, topic.records);
    const beforeIceberg = await icebergCount(lake);
    const beforeDelta = (await deltaRows(deltaTable)).length;
    await assert.rejects(zombie.processBatch(pending), (error) => {
      assert.ok(error instanceof SinkFanoutError);
      assert.equal(error.statuses.get('iceberg').error.code, 'WRITER_FENCED');
      assert.equal(error.statuses.get('delta').error.code, 'WRITER_FENCED');
      return true;
    });
    assert.equal(await icebergCount(lake), beforeIceberg);
    assert.equal((await deltaRows(deltaTable)).length, beforeDelta);
  });

  await t.test('reject a regressed broker and require approval for topic recreation', async () => {
    topic.produce(2);
    const sink = await coordinator({ epoch: 5 });
    const oldGroupOffsets = [...groupOffsets];
    const checkpoint = (await sink.checkpoints()).get('iceberg');
    const lowerEnd = (checkpoint.nextOffsets.get(0) ?? 0n) - 1n;
    const regressed = new FakeKafkaJsConsumer(topic, topic.records, groupOffsets);
    await assert.rejects(runFastKafkaJsSink(regressed, sink, {
      fetchOffsetBounds: async () => [
        { partition: 0, low: 0n, high: lowerEnd },
        { partition: 1, low: 0n, high: checkpoint.nextOffsets.get(1) },
      ],
    }), (error) => error.code === 'OFFSET_REGRESSION');
    assert.deepEqual(regressed.groupOffsets, oldGroupOffsets);

    topic.recreate('orders-incarnation-2');
    topic.produce(6);
    const rejected = await coordinator({ epoch: 5 });
    const resetOffsets = [0n, 0n];
    const refusedConsumer = new FakeKafkaJsConsumer(topic, topic.records, resetOffsets);
    await assert.rejects(runFastKafkaJsSink(refusedConsumer, rejected),
      (error) => error.code === 'TOPIC_RECREATED');
    assert.deepEqual(refusedConsumer.groupOffsets, resetOffsets);

    const approvals = [];
    const accepted = await coordinator({
      epoch: 6,
      icebergOptions: {
        acceptTopicReset: async (previous, current) => {
          approvals.push([previous, current]);
          return true;
        },
      },
      deltaOptions: {
        acceptTopicReset: async (previous, current) => {
          approvals.push([previous, current]);
          return true;
        },
      },
    });
    const acceptedConsumer = new FakeKafkaJsConsumer(topic, topic.records, resetOffsets);
    await runFastKafkaJsSink(acceptedConsumer, accepted);
    assert.equal(approvals.length, 2);
    assert.equal(await icebergCount(lake), 40n);
    assert.equal((await deltaRows(deltaTable)).length, 40);
    assertDeltaUnique(await deltaRows(deltaTable));
    assert.ok(acceptedConsumer.commitCalls.length > 0);
  });

  await t.test('checkpoint a branch, fast-forward it, and replay into the lagging sink', async () => {
    const mainBefore = await icebergCount(lake);
    const { metadata } = await catalog.loadTableMetadata(identifier);
    const mainHead = metadata['current-snapshot-id'];
    await catalog.setRef(identifier, 'ingest', mainHead, 'branch');
    const pending = topic.produce(4);
    const branch = await coordinator({
      epoch: 7,
      icebergOptions: { branch: 'ingest' },
      icebergOnly: true,
    });
    await branch.processBatch(pending);
    assert.equal(await icebergCount(lake), mainBefore);
    const [[branchCount]] = await lake.rows(
      "SELECT COUNT(*) FROM orders_events VERSION AS OF 'ingest'",
      sql,
    );
    assert.equal(branchCount, mainBefore + 4n);
    assert.equal((await deltaRows(deltaTable)).length, 40);
    await catalog.fastForwardBranch(identifier, 'main', 'ingest');
    assert.equal(await icebergCount(lake), mainBefore + 4n);

    groupOffsets = topic.nextOffsets.map((offset) => offset);
    const replay = await coordinator({ epoch: 7 });
    const replayConsumer = await consume(replay, topic.records);
    assert.ok(replayConsumer.seekCalls.length > 0);
    assert.equal((await deltaRows(deltaTable)).length, 44);
    assertDeltaUnique(await deltaRows(deltaTable));
    assert.deepEqual(await icebergCounts(lake), { count: 44n, distinct: 44n });
    assert.equal(pending.length, 4);
  });

  await t.test('audit offsets and per-sink row shape through SQL and Delta scans', async () => {
    const [[count, distinct, sum]] = await lake.rows(
      'SELECT COUNT(*), COUNT(DISTINCT topic_id, kafka_partition, kafka_offset), ' +
        'SUM(amount) FROM orders_events',
      sql,
    );
    assert.equal(count, 44n);
    assert.equal(distinct, 44n);
    assert.equal(sum, amount((await deltaRows(deltaTable))
      .reduce((total, row) => total + row.cents, 0n)));
    const audit = await lake.rows(
      "SELECT snapshot_id, summary['kafka.lakehouse-ts.writer-epoch'], " +
        "summary['kafka.lakehouse-ts.commit-id'] FROM orders_events.snapshots " +
        "WHERE summary['kafka.lakehouse-ts.writer-epoch'] IS NOT NULL " +
        'ORDER BY committed_at',
      sql,
    );
    assert.ok(audit.length >= 6);
    assert.ok(audit.every(([, epoch, commitId]) => epoch !== null && commitId !== null));
    const rows = await deltaRows(deltaTable);
    assert.equal(rows.length, 44);
    assertDeltaUnique(rows);
    assert.ok(rows.every(({ cents, amount: deltaAmount }) =>
      typeof cents === 'bigint' && deltaAmount === undefined));
  });
});
