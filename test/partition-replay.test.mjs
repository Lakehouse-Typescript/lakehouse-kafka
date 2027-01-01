import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaLakehouseSink } from '../dist/index.js';
import { SKIPPED_ROW } from '../dist/skipped-row.js';

const source = { topic: 'orders', groupId: 'ledger', topicIdentity: 'orders-v1' };
const base = 9_007_199_254_740_993n;
const event = (partition, offset) => ({
  topic: source.topic, partition, offset, key: 'order', value: 'paid',
});

test('one lagging partition keeps only its pending records in delivery order', async () => {
  const high = event(1, base + 9n);
  const low = event(1, String(base + 3n));
  const records = Object.freeze([
    event(0, 0), high, event(1, base), event(0, 8), low,
    { ...high, offset: String(high.offset) }, event(1, base + 1n),
  ]);
  const target = new Map([[0, 9n], [1, base + 10n]]);
  const writes = new Map();
  const mapped = [];
  const bindings = ['ahead', 'behind'].map((name) => {
    const checkpoint = {
      sink: name, topicIdentity: source.topicIdentity, initialized: true, writerEpoch: 0n,
      nextOffsets: name === 'ahead' ? target : new Map([[0, 9n], [1, base + 2n]]),
    };
    return {
      adapter: {
        name,
        async checkpoint() { return checkpoint; },
        async writeBatch(batch, rows) {
          writes.set(name, { batch, rows });
          return {
            checkpoint: { ...checkpoint, nextOffsets: target },
            insertedRows: rows.filter((row) => row !== SKIPPED_ROW).length,
            commitId: name,
          };
        },
      },
      mapRecord(record) {
        mapped.push([name, record.offset]);
        return { offset: record.offset };
      },
    };
  });

  const result = await new KafkaLakehouseSink(source, bindings).processBatch(records, {
    readFrom: new Map([[1, base + 2n]]),
  });
  assert.deepEqual(result.targetOffsets, target);
  assert.deepEqual(result.safeOffsets, target);
  assert.deepEqual(mapped, [['behind', high.offset], ['behind', low.offset]]);
  assert.deepEqual(writes.get('ahead'), { batch: [high, low], rows: [SKIPPED_ROW, SKIPPED_ROW] });
  assert.deepEqual(writes.get('behind'), {
    batch: [high, low], rows: [{ offset: high.offset }, { offset: low.offset }],
  });
});

test('fully covered replays still reject conflicting deliveries at a single offset', async () => {
  const target = new Map([[0, 1n], [1, base + 3n]]);
  const sink = new KafkaLakehouseSink(source, [{
    adapter: {
      name: 'ledger',
      async checkpoint() {
        return {
          sink: 'ledger', topicIdentity: source.topicIdentity, initialized: true, writerEpoch: 0n,
          nextOffsets: new Map([[0, 5n], [1, base + 3n]]),
        };
      },
      async writeBatch() { assert.fail('unexpected write'); },
    },
    mapRecord() { assert.fail('unexpected mapping'); },
  }]);
  const records = [event(1, base + 2n), event(0, 0), event(1, base), event(0, '0000')];
  const result = await sink.processBatch(records);
  assert.deepEqual(result.targetOffsets, target);
  assert.equal(result.safeOffsets.get(0), 5n);
  assert.equal(result.statuses.get('ledger').insertedRows, 0);
  await assert.rejects(sink.processBatch([...records, { ...event(0, 0n), value: 'void' }]),
    /conflicting records/u);
});

test('invalid replay checkpoints stop delivery before mapping or quarantine', async () => {
  const valid = {
    sink: 'ledger', topicIdentity: source.topicIdentity, initialized: true, writerEpoch: 0n,
    nextOffsets: new Map([[0, 1n]]),
  };
  const checkpoints = [
    ...[NaN, Infinity, -1n, '9', 1, null].map((offset) => ({
      ...valid, nextOffsets: new Map([[0, offset]]),
    })),
    { ...valid, nextOffsets: new Map([['0', 1n]]) },
    { ...valid, nextOffsets: new Map([[-1, 1n]]) },
    { ...valid, nextOffsets: {} },
    { ...valid, writerEpoch: NaN },
    { ...valid, writerEpoch: -1n },
  ];
  for (const bad of checkpoints) {
    const calls = [];
    const sink = new KafkaLakehouseSink(source, [{
      adapter: {
        name: 'ledger',
        async checkpoint() { return bad; },
        async writeBatch() { calls.push('write'); },
      },
      mapRecord() { calls.push('map'); },
    }], { onPoisonBatch() { calls.push('skip'); return 'skip'; } });
    await assert.rejects(sink.checkpoints(), { code: 'INVALID_CHECKPOINT' });
    for (const context of [undefined, { checkpoints: new Map([['ledger', bad]]) }]) {
      await assert.rejects(sink.processBatch([event(0, 0n)], context), (error) => {
        assert.equal(error.statuses.get('ledger').error.code, 'INVALID_CHECKPOINT');
        return true;
      });
    }
    assert.deepEqual(calls, []);
  }
});

test('a malformed write acknowledgement cannot confirm a payment or trigger a skip', async () => {
  const checkpoint = {
    sink: 'ledger', topicIdentity: source.topicIdentity, initialized: false, writerEpoch: 0n,
    nextOffsets: new Map(),
  };
  let decisions = 0;
  const sink = new KafkaLakehouseSink(source, [{
    adapter: {
      name: 'ledger',
      async checkpoint() { return checkpoint; },
      async writeBatch() {
        return {
          checkpoint: { ...checkpoint, nextOffsets: new Map([[0, Infinity]]) },
          insertedRows: 1, commitId: 'invalid',
        };
      },
    },
    mapRecord() { return { paid: true }; },
  }], { onPoisonBatch() { decisions++; return 'skip'; } });
  await assert.rejects(sink.processBatch([event(0, 0n)]), (error) => {
    assert.equal(error.statuses.get('ledger').error.code, 'INVALID_CHECKPOINT');
    return true;
  });
  assert.equal(decisions, 0);
});
