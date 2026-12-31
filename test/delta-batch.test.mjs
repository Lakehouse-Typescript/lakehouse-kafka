import assert from 'node:assert/strict';
import test from 'node:test';
import { DeltaSinkAdapter } from '../dist/index.js';
import { deltaAppId, resolveSource } from '../dist/checkpoint.js';
import { SKIPPED_ROW } from '../dist/skipped-row.js';

const source = { topic: 'orders', topicIdentity: 'sale', groupId: 'balance' };
const resolved = await resolveSource(source);
const record = (partition, offset) => ({ topic: source.topic, partition, offset, value: 'paid' });
const id = (epoch, partition) => deltaAppId(resolved, epoch, partition);

class GroupedTable {
  metadata = { id: 'events' };
  version = 0n;
  markers = new Map();
  commits = [];
  refreshes = 0;
  async latest() { this.refreshes++; return this; }
  transactionVersions(prefix) {
    return new Map([...this.markers].filter(([key]) => key.startsWith(prefix)));
  }
  async append(rows, { transaction, retries }) {
    assert.equal(retries, 0);
    return this.save(rows, [transaction]);
  }
  async appendWithTransactions(rows, transactions) {
    assert.ok(transactions.length > 1);
    return this.save(rows, transactions);
  }
  save(rows, transactions) {
    this.commits.push({ rows, transactions });
    for (const { appId, version } of transactions) { this.markers.set(appId, version); }
    this.version++;
    return this;
  }
}

test('one Delta commit covers interleaved partitions, skips, high offsets and descending delivery', async () => {
  const table = new GroupedTable();
  const sink = new DeltaSinkAdapter(table, source);
  const high = 9007199254740993n;
  const batch = [record(2, '9'), record(0, high), record(1, 3), record(2, 5), record(0, String(high))];
  const rows = [{ n: 9 }, { n: 0 }, SKIPPED_ROW, { n: 5 }, { n: 0 }];
  const saved = await sink.writeBatch(batch, rows, 2n);
  assert.equal(table.refreshes, 1);
  assert.equal(saved.insertedRows, 3);
  assert.deepEqual(table.commits, [{
    rows: [{ n: 0 }, { n: 9 }, { n: 5 }],
    transactions: [
      { appId: id(2n, 0), version: high + 1n },
      { appId: id(2n, 1), version: 4n },
      { appId: id(2n, 2), version: 10n },
    ],
  }]);
  assert.deepEqual([...saved.checkpoint.nextOffsets], [[0, high + 1n], [1, 4n], [2, 10n]]);
  const replay = await sink.writeBatch(batch, rows, 3n);
  assert.equal(replay.insertedRows, 0);
  assert.equal(table.version, 1n);
  await sink.writeBatch([record(2, 10), record(1, 4)], [SKIPPED_ROW, SKIPPED_ROW], 3n);
  assert.deepEqual(table.commits[1].rows, []);
  assert.equal(table.markers.get(id(3n, 1)), 5n);
  assert.equal(table.markers.get(id(3n, 2)), 11n);
});

test('a Delta conflict rebuilds only the remaining rows and markers', async () => {
  const table = new GroupedTable();
  table.appendWithTransactions = async () => {
    table.markers.set(id(4n, 0), 11n);
    table.markers.set(id(4n, 1), 2n);
    throw Object.assign(new Error('race'), { deltaCode: 'COMMIT_CONFLICT' });
  };
  const adapter = new DeltaSinkAdapter(table, source, { conflictRetries: 1 });
  const result = await adapter.writeBatch(
    [record(0, 10), record(1, 1), record(1, 2)], [{ a: 10 }, { a: 1 }, { a: 2 }], 4n,
  );
  assert.equal(result.insertedRows, 1);
  assert.equal(table.refreshes, 2);
  assert.deepEqual(table.commits, [{ rows: [{ a: 2 }], transactions: [{ appId: id(4n, 1), version: 3n }] }]);
});

test('a successor can fence every partition during a grouped Delta retry', async () => {
  const table = new GroupedTable();
  table.appendWithTransactions = async () => {
    table.markers.set(id(5n, 2), 1n);
    throw Object.assign(new Error('race'), { deltaCode: 'COMMIT_CONFLICT' });
  };
  const adapter = new DeltaSinkAdapter(table, source);
  await assert.rejects(adapter.writeBatch([record(0, 0), record(1, 0)], [{}, {}], 3n), { code: 'WRITER_FENCED' });
  assert.equal(table.commits.length, 0);
});

test('missing markers and uncertain outcomes cannot acknowledge a grouped Delta batch', async () => {
  for (const uncertain of [false, true]) {
    const table = new GroupedTable();
    table.appendWithTransactions = async (rows, transactions) => {
      if (!uncertain) { return table.save(rows, transactions.slice(0, 1)); }
      table.save(rows, transactions);
      throw Object.assign(new Error('unknown'), { deltaCode: 'COMMIT_STATE_UNKNOWN' });
    };
    const adapter = new DeltaSinkAdapter(table, source);
    const send = () => adapter.writeBatch([record(0, 0), record(1, 0)], [{}, {}], 1n);
    await assert.rejects(send(), uncertain ? { deltaCode: 'COMMIT_STATE_UNKNOWN' } : { code: 'OFFSET_REGRESSION' });
    if (uncertain) { assert.equal((await send()).insertedRows, 0); }
    assert.equal(table.commits.length, 1);
  }
});

test('a grouped append on a table without an ID must still return every marker', async () => {
  const table = new GroupedTable();
  table.metadata = undefined;
  const adapter = new DeltaSinkAdapter(table, source);
  await adapter.writeBatch([record(0, 0), record(1, 0)], [{}, {}]);
  table.appendWithTransactions = async (rows, transactions) => table.save(rows, transactions.slice(1));
  await assert.rejects(adapter.writeBatch([record(0, 1), record(1, 1)], [{}, {}]), { code: 'OFFSET_REGRESSION' });
});

test('a refreshed handle cannot lose grouped writes and publish just the first marker', async () => {
  const table = new GroupedTable();
  const older = new GroupedTable();
  older.appendWithTransactions = undefined;
  table.latest = async () => older;
  const adapter = new DeltaSinkAdapter(table, source);
  await assert.rejects(adapter.writeBatch([record(0, 0), record(1, 0)], [{}, {}]), { code: 'INVALID_CHECKPOINT' });
  assert.equal(older.commits.length, 0);
});

test('a Delta refresh cannot change validated offsets between mapping and commit', async () => {
  const table = new GroupedTable();
  const adapter = new DeltaSinkAdapter(table, source);
  const first = record(0, '9007199254740993');
  const second = record(1, 8n);
  table.latest = async () => {
    first.offset = '9007199254741993';
    second.offset = 10n;
    return table;
  };
  const result = await adapter.writeBatch([first, second], [{ id: 1 }, SKIPPED_ROW], 2n);
  assert.deepEqual([...result.checkpoint.nextOffsets], [[0, 9007199254740994n], [1, 9n]]);
  assert.deepEqual(table.commits[0].rows, [{ id: 1 }]);
});

test('ordered Delta batches read each position once even on retries and replays', async () => {
  const table = new GroupedTable();
  const adapter = new DeltaSinkAdapter(table, source, { conflictRetries: 1 });
  let reads = 0;
  const events = Array.from({ length: 5000 }, (_, index) => ({
    ...record(index % 2, index), get offset() { reads++; return String(index); },
  }));
  const rows = events.map((_, id) => ({ id }));
  const save = table.appendWithTransactions.bind(table);
  table.appendWithTransactions = async () => {
    table.appendWithTransactions = save;
    throw Object.assign(new Error('competing commit'), { deltaCode: 'COMMIT_CONFLICT' });
  };
  assert.equal((await adapter.writeBatch(events, rows)).insertedRows, rows.length);
  assert.equal(reads, events.length);
  assert.equal((await adapter.writeBatch(events, rows)).insertedRows, 0);
  assert.equal(reads, 2 * events.length);
});
