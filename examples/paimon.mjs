import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as wait } from 'node:timers/promises';
import { createKafkaTestBroker } from 'kafka-platform/testing';
import kafkajs from 'kafkajs';
import { createTable, openTable, s } from 'paimon-typescript';
import {
  KafkaLakehouseSink, PaimonSinkAdapter, kafkaPlatformOffsetBounds, runKafkaClientSink, runKafkaJsSink,
} from 'lakehouse-kafka';

const topic = 'orders';
const groupId = 'paimon-report';
const source = { topic, groupId, topicIdentity: 'orders-generation-1' };
const id = 9_007_199_254_740_993n;

async function committed(client) {
  const result = await client.admin.groups.fetchOffsets({ groupId });
  return result.topics.find(t => t.name === topic)?.partitions[0]?.committedOffset;
}

async function consume(broker, client, sink, start, target, useKafkaJs) {
  const stop = new AbortController();
  const signal = AbortSignal.any([stop.signal, AbortSignal.timeout(15_000)]);
  const options = {
    signal, maxBatchWaitMs: 0, fetchOffsetBounds: kafkaPlatformOffsetBounds(client.admin),
    onAssignment: offsets => assert.equal(offsets.get(0), start),
  };
  const run = useKafkaJs
    ? runKafkaJsSink(new kafkajs.Kafka({ brokers: broker.brokers, logLevel: kafkajs.logLevel.NOTHING })
      .consumer({ groupId, maxWaitTimeInMs: 50 }), sink, options)
    : runKafkaClientSink(client, sink, {
      ...options, consumerOptions: { groupProtocol: 'classic', fetchMaxWaitMs: 25 },
    });
  async function poll() {
    while (!signal.aborted && await committed(client) !== target) { await wait(20); }
    signal.throwIfAborted();
  }
  try {
    await Promise.race([run, poll()]);
  } finally {
    stop.abort();
    await run;
  }
  assert.equal(await committed(client), target);
}

async function exercise(directory, broker) {
  const audit = join(directory, 'audit');
  const latest = join(directory, 'latest');
  const fields = { id: s.bigint(), total: s.int() };
  await createTable(audit, fields, { fileFormat: 'avro' });
  await createTable(latest, fields, { primaryKey: 'id', fileFormat: 'parquet' });
  const pins = new Map();

  async function batch(start, totals, useKafkaJs) {
    const client = broker.client();
    try {
      await client.send({
        topic, messages: totals.map(total => ({
          partition: 0, key: String(id), value: total === null ? null : String(total),
        })),
      });
      const adapters = await Promise.all([audit, latest].map(async (path, index) => {
        const name = index === 0 ? 'audit' : 'latest';
        return new PaimonSinkAdapter(await openTable(path), source, { name, expectedStreamId: pins.get(name) });
      }));
      function mapRecord({ key, value }) {
        if (value === null) { return undefined; }
        return { id: BigInt(Buffer.from(key).toString()), total: Number(Buffer.from(value).toString()) };
      }
      const sink = new KafkaLakehouseSink(source, adapters.map(adapter => ({ adapter, mapRecord })));
      const next = start + BigInt(totals.length);
      await consume(broker, client, sink, start, next, useKafkaJs);
      for (const adapter of adapters) {
        assert.equal((await adapter.checkpoint()).nextOffsets.get(0), next);
        pins.set(adapter.name, adapter.streamId);
      }
      console.log(useKafkaJs ? 'KafkaJS' : 'Kafka Platform', String(start), 'to', String(next));
    } finally {
      await client.disconnectAsync();
    }
  }

  await batch(0n, [12, 37], false);
  await broker.crash();
  await broker.restart();
  await batch(2n, [null], true);
  for (const path of [latest, audit]) {
    const table = await openTable(path);
    assert.equal(table.snapshot.deltaRecordCount, 0);
    await table.compact();
  }
  await batch(3n, [42], false);
  const rows = await (await openTable(audit)).read();
  assert.deepEqual(rows, [12, 37, 42].map(total => ({ id, total })));
  assert.deepEqual(await (await openTable(latest)).read(), [{ id, total: 42 }]);
  console.log('Three audit rows and one current order. Both tables and the group reached offset 4.');
}

const directory = await mkdtemp(join(tmpdir(), 'paimon-orders-'));
try {
  const broker = await createKafkaTestBroker({ brokerOptions: {
    groupInitialRebalanceDelayMs: 0, offsetsTopicPartitions: 1, transactionStateTopicPartitions: 1,
  } });
  try {
    await exercise(directory, broker);
  } finally {
    await broker.close();
  }
} finally {
  await rm(directory, { recursive: true, force: true });
}
