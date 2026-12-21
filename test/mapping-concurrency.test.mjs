import assert from 'node:assert/strict';
import { setImmediate } from 'node:timers/promises';
import test from 'node:test';
import { KafkaLakehouseSink } from '../dist/index.js';

const source = { topic: 'orders', groupId: 'orders', topicIdentity: 'orders-v1' };

test('mapping concurrency is bounded across sinks and keeps record order', async () => {
  let active = 0;
  let maximum = 0;
  const writes = new Map();
  const bindings = ['one', 'two'].map((name) => {
    const checkpoint = { sink: name, topicIdentity: 'orders-v1', nextOffsets: new Map(), writerEpoch: 0n, initialized: true };
    return {
      adapter: {
        name,
        async checkpoint() { return checkpoint; },
        async writeBatch(records, rows) {
          writes.set(name, rows);
          const next = BigInt(records.at(-1).offset) + 1n;
          return { checkpoint: { ...checkpoint, nextOffsets: new Map([[0, next]]) }, insertedRows: rows.length, commitId: name };
        },
      },
      async mapRecord(record) {
        active += 1;
        maximum = Math.max(maximum, active);
        try {
          await setImmediate();
          return { name, offset: record.offset };
        } finally {
          active -= 1;
        }
      },
    };
  });
  const records = Array.from({ length: 20 }, (_, index) => ({ topic: 'orders', partition: 0, offset: String(index), value: index }));
  const sink = new KafkaLakehouseSink(source, bindings, { mappingConcurrency: 3 });
  await sink.processBatch(records);
  assert.equal(maximum, 3);
  for (const name of ['one', 'two']) {
    assert.deepEqual(writes.get(name), records.map(({ offset }) => ({ name, offset })));
  }
});

test('mapping concurrency must be a positive integer', () => {
  const bindings = [{ adapter: { name: 'one' }, mapRecord: () => undefined }];
  for (const mappingConcurrency of [0, -1, 1.5, Infinity]) {
    assert.throws(() => new KafkaLakehouseSink(source, bindings, { mappingConcurrency }),
      (error) => error.code === 'INVALID_ARGUMENT');
  }
});
