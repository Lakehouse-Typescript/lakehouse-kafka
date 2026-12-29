import assert from 'node:assert/strict';
import { setImmediate } from 'node:timers/promises';
import test from 'node:test';
import { KafkaLakehouseSink, runKafkaJsSink, schemaRegistryMapper, SinkFanoutError } from '../dist/index.js';
import { SKIPPED_ROW } from '../dist/skipped-row.js';
import { DeterministicTopic, FakeKafkaJsConsumer } from './support/fake-kafka.mjs';

const source = { topic: 'orders', groupId: 'warehouse', topicIdentity: 'v1' };
const record = (offset, value = Buffer.of(Number(offset)), partition = 0) => ({
  topic: source.topic, partition, offset, value,
});
const message = (value) => ({ schemaId: 17, schemaType: 'AVRO', value });

class Adapter {
  rows = [];
  nextOffsets = new Map();

  constructor(name) { this.name = name; }

  async checkpoint() {
    return { sink: this.name, topicIdentity: 'v1', nextOffsets: new Map(this.nextOffsets),
      writerEpoch: 0n, initialized: true };
  }

  async writeBatch(records, rows) {
    if (this.failure) throw this.failure;
    const count = this.rows.length;
    for (const [index, { partition, offset }] of records.entries()) {
      if (BigInt(offset) < (this.nextOffsets.get(partition) ?? 0n)) {
        assert.equal(rows[index], SKIPPED_ROW);
        continue;
      }
      if (rows[index] !== SKIPPED_ROW) this.rows.push(rows[index]);
      this.nextOffsets.set(partition, BigInt(offset) + 1n);
    }
    return { checkpoint: await this.checkpoint(), insertedRows: this.rows.length - count, commitId: this.name };
  }
}

for (const mappingConcurrency of [1, 3, 64]) {
  test('a shared decode keeps projection order and mappingConcurrency=' + mappingConcurrency, async () => {
    const seen = [];
    let active = 0;
    let peak = 0;
    const orders = schemaRegistryMapper({
      async decode(bytes, options) {
        assert.deepEqual(options, { subject: 'orders-value' });
        seen.push(bytes[0]);
        await setImmediate();
        return message({ id: BigInt(bytes[0]) + 9007199254740993n });
      },
    }, { subject: 'orders-value' });
    const inputs = Array.from({ length: 20 }, (_, i) => record(i));
    const bindings = ['facts', 'ledger', 'audit', 'index'].map((name) => ({
      adapter: new Adapter(name),
      mapRecord: orders(async ({ schemaId, value }, row, actual) => {
        peak = Math.max(peak, ++active);
        await setImmediate();
        --active;
        assert.equal(actual.topicIdentity, 'v1');
        assert.equal(row, inputs[row.offset]);
        return { name, schemaId, id: value.id };
      }),
    }));
    const sink = new KafkaLakehouseSink(source, bindings, { mappingConcurrency });
    const batch = [...inputs, { ...inputs.at(-1), offset: '19' }, record(20, null)];
    const result = await sink.processBatch(batch);
    assert.equal(result.safeOffsets.get(0), 21n);
    assert.equal(peak, mappingConcurrency);
    for (const { adapter } of bindings) {
      assert.deepEqual(adapter.rows, inputs.map(({ offset }) =>
        ({ name: adapter.name, schemaId: 17, id: 9007199254740993n + BigInt(offset) })));
    }
    await sink.processBatch(batch);
    assert.deepEqual(seen, inputs.map(({ offset }) => offset));
  });
}

test('simultaneous batches using the same record and mapper each get their own decode', async () => {
  let count = 0;
  const orders = schemaRegistryMapper({ async decode() { return message(++count); } });
  const batch = [record(1)];
  const sinks = [0, 1].map(() => new KafkaLakehouseSink(source, ['one', 'two'].map((name) => ({
    adapter: new Adapter(name),
    mapRecord: orders(async ({ value }) => { await setImmediate(); return { value }; }),
  })), { mappingConcurrency: 1 }));
  await Promise.all(sinks.map((sink) => sink.processBatch(batch)));
  assert.equal(count, 2);
});

test('reader selection is isolated by mapper and pinned when the mapper is created', async () => {
  const calls = [];
  const serde = { async decode(bytes, { reader }) {
    calls.push(reader.version);
    return { ...message(bytes[0]), reader: { ...reader, id: reader.version + 10 } };
  } };
  const reader = { subject: 'orders-value', version: 2 };
  const first = schemaRegistryMapper(serde, { reader });
  reader.version = 3;
  const second = schemaRegistryMapper(serde, { reader });
  const bindings = [first, second, first].map((map, index) => ({
    adapter: new Adapter(String(index)),
    mapRecord: map(({ schemaId, reader }) => ({ writer: schemaId, reader: reader.id })),
  }));
  const raw = new Adapter('raw');
  const sink = new KafkaLakehouseSink(source, [
    ...bindings, { adapter: raw, mapRecord: ({ value }) => ({ bytes: value }) },
  ]);
  const bytes = Uint8Array.of(1);
  const result = await sink.processBatch([record(0, bytes), record(0, bytes, 1), record(1, null, 1)]);
  assert.deepEqual(calls, [2, 3, 2, 3]);
  assert.deepEqual(result.safeOffsets, new Map([[0, 1n], [1, 2n]]));
  assert.deepEqual(bindings.map(({ adapter }) => adapter.rows[0]), [
    { writer: 17, reader: 12 }, { writer: 17, reader: 13 }, { writer: 17, reader: 12 },
  ]);
  assert.deepEqual(raw.rows, [{ bytes }, { bytes }, { bytes: null }]);
});

test('a decoder must confirm the requested reader before any sink can write', async () => {
  const reader = { subject: 'orders', version: 2 };
  for (const actual of [undefined, { ...reader, version: 1, id: 1 }, { ...reader, subject: 'other', id: 2 },
    reader, { ...reader, id: -1 }, { ...reader, id: 2 ** 31 }]) {
    const map = schemaRegistryMapper({ async decode() { return { ...message(1), reader: actual }; } }, { reader });
    const adapter = new Adapter('orders');
    const sink = new KafkaLakehouseSink(source, [{ adapter, mapRecord: map(() => assert.fail()) }]);
    await assert.rejects(sink.processBatch([record(1)]), SinkFanoutError);
    assert.match(sink.statuses.get('orders').error.message, /reader orders version 2/);
    assert.equal(adapter.nextOffsets.size, 0);
  }
});

test('one failed decode quarantines a position across sinks and retries the same object with fresh data', async () => {
  const malformed = new Error('malformed frame');
  const calls = [];
  const failures = [];
  let retry = true;
  const map = schemaRegistryMapper({
    decode(bytes) {
      calls.push(bytes[0]);
      if (bytes[0] === 1) throw malformed;
      return Promise.resolve(message(bytes[0]));
    },
  });
  const bindings = ['orders', 'audit'].map((name) => ({
    adapter: new Adapter(name), mapRecord: map(({ value }) => ({ value })),
  }));
  const raw = new Adapter('raw');
  const sink = new KafkaLakehouseSink(source, [
    ...bindings, { adapter: raw, mapRecord: ({ offset }) => ({ offset }) },
  ], {
    mappingConcurrency: 1,
    onPoisonBatch(info) { failures.push(info); return retry ? 'retry' : 'skip'; },
  });
  const batch = [record(0), record(1), record(2), record(3, null)];
  await assert.rejects(sink.processBatch(batch), SinkFanoutError);
  assert.deepEqual(failures[0].records, [batch[1]]);
  assert.deepEqual(failures[0].failures[0].sinks, ['orders', 'audit']);
  assert.deepEqual(failures[0].failures[0].errors, [malformed, malformed]);
  assert.equal(raw.nextOffsets.size, 0);
  for (const { adapter } of bindings) assert.equal(adapter.nextOffsets.size, 0);
  retry = false;
  const result = await sink.processBatch(batch);
  assert.deepEqual(calls, [0, 1, 2, 0, 1, 2]);
  assert.equal(result.safeOffsets.get(0), 4n);
  for (const { adapter } of bindings) assert.deepEqual(adapter.rows, [{ value: 0 }, { value: 2 }]);
  assert.deepEqual(raw.rows, [{ offset: 0 }, { offset: 2 }, { offset: 3 }]);
});

test('KafkaJS waits for every destination and retries only pending projections after a failed write', async () => {
  const topic = new DeterministicTopic(source.topic, source.topicIdentity, 1);
  const rows = topic.produce(3);
  rows.at(-1).value = null;
  const consumer = new FakeKafkaJsConsumer(topic, rows);
  let attempts = 0;
  const map = schemaRegistryMapper({ async decode(bytes) { attempts++; return message(JSON.parse(bytes)); } });
  const projections = [];
  const bindings = ['orders', 'audit'].map((name) => ({
    adapter: new Adapter(name),
    mapRecord: map(({ value }) => { projections.push(name); return { id: value.orderId }; }),
  }));
  const sink = new KafkaLakehouseSink(source, bindings);
  const audit = bindings[1].adapter;
  audit.failure = Object.assign(new Error('temporarily offline'), { code: 'ECONNRESET' });
  await runKafkaJsSink(consumer, sink, {
    maxBatchWaitMs: 0,
    destinationRetry: { maxRetries: 1, initialBackoffMs: 1 },
    onRetry() {
      assert.deepEqual(consumer.commitCalls, []);
      assert.equal(bindings[0].adapter.nextOffsets.get(0), 3n);
      assert.equal(audit.nextOffsets.size, 0);
      audit.failure = undefined;
    },
  });
  assert.equal(attempts, 4);
  assert.deepEqual(projections, ['orders', 'audit', 'orders', 'audit', 'audit', 'audit']);
  for (const { adapter } of bindings) assert.deepEqual(adapter.rows, [{ id: '1' }, { id: '2' }]);
  assert.deepEqual(consumer.groupOffsets, [3n]);
});

test('tombstones, decoded null and empty bytes have separate meanings, including direct mapper calls', async () => {
  const map = schemaRegistryMapper({ async decode(bytes) {
    return bytes.length ? null : { ...message(null), schemaType: 'PROTOBUF', messageName: 'Order' };
  } });
  const project = map(({ value, messageName }) => ({ value, messageName }));
  assert.equal(await project(record(0, null), source), undefined);
  assert.deepEqual(await project(record(1, new Uint8Array()), source), { value: null, messageName: 'Order' });
  await assert.rejects(project(record(2), source), /non-null Kafka value/);
  assert.throws(() => project(record(3, 'text'), source), /Kafka value bytes/);
});

test('mapper setup validates decoder, projection, context and reader version', () => {
  const invalid = { code: 'INVALID_ARGUMENT' };
  const serde = { async decode() { return message('ok'); } };
  assert.throws(() => schemaRegistryMapper({}), invalid);
  assert.throws(() => schemaRegistryMapper(serde)(null), invalid);
  for (const subject of ['', ' ', 1]) assert.throws(() => schemaRegistryMapper(serde, { subject }), invalid);
  for (const reader of [null, {}, { subject: '', version: 1 }, { subject: 's', version: 'latest' },
    { subject: 's', version: 0 }, { subject: 's', version: 1.5 }]) {
    assert.throws(() => schemaRegistryMapper(serde, { reader }), invalid);
  }
});
