import assert from 'node:assert/strict';
import test from 'node:test';
import { isRetryableDestinationError, resolveDestinationRetry } from '../dist/destination-retry.js';
import { KafkaLakehouseError } from '../dist/errors.js';
import { isCommitConflict } from '../dist/sink-utils.js';
import { KafkaLakehouseSink, SinkFanoutError } from '../dist/coordinator.js';

test('uncertain writes take precedence over conflicts and transient errors', () => {
  const custom = resolveDestinationRetry({ shouldRetry: () => true });
  for (const field of ['code', 'deltaCode', 'icebergCode', 'sqlCode']) {
    for (const code of ['COMMIT_STATE_UNKNOWN', 'FILE_WRITE_STATE_UNKNOWN']) {
      const unknown = { [field]: code, status: 409 };
      const wrapped = { status: 503, cause: unknown };
      for (const error of [unknown, wrapped]) {
        assert.equal(isCommitConflict(error), false, field + ':' + code);
        assert.equal(isRetryableDestinationError(error), false, field + ':' + code);
        assert.equal(custom.shouldRetry(error), false, field + ':' + code);
      }
    }
  }
});

test('typed conflicts and untyped HTTP conflicts remain distinct', () => {
  assert.equal(isCommitConflict({ status: 409 }), true);
  assert.equal(isCommitConflict({ icebergCode: 'COMMIT_CONFLICT', status: 409 }), true);
  assert.equal(isCommitConflict({ deltaCode: 'COMMIT_CONFLICT' }), true);
  assert.equal(isCommitConflict({ code: 'DELTA_COMMIT_CONFLICT' }), true);
  assert.equal(isCommitConflict({ icebergCode: 'CATALOG_ALREADY_EXISTS', status: 409 }), false);
  assert.equal(isRetryableDestinationError({ icebergCode: 'CATALOG_ALREADY_EXISTS', status: 409 }), false);
  assert.equal(isRetryableDestinationError({ code: 'WRITER_FENCED', status: 409 }), false);
  assert.equal(isRetryableDestinationError({ deltaCode: 'COMMIT_CONFLICT', status: 409 }), true);
  assert.equal(isCommitConflict({ status: 409, cause: { name: 'AbortError' } }), false);
});

test('checkpoint failures and cancellation override transient responses, even inside a fanout', () => {
  const custom = resolveDestinationRetry({ shouldRetry: () => true });
  for (const code of [
    'CHECKPOINT_EXPIRED', 'UNINITIALIZED_TABLE', 'DELTA_TRANSACTION_RETENTION',
    'OFFSET_RETENTION_GAP', 'BROKER_OFFSET_AHEAD', 'BROKER_OFFSET_BEHIND', 'SINK_COMMIT_FAILED', 'ABORT_ERR',
  ]) {
    const cause = new AggregateError([{ code: 'ETIMEDOUT' }, { code }]);
    const error = { status: 503, cause };
    const fanout = new SinkFanoutError(new Map([
      ['audit', { confirmed: true }],
      ['latest', { confirmed: false, error }],
    ]));
    assert.equal(isCommitConflict({ status: 409, cause: fanout }), false, code);
    assert.equal(isRetryableDestinationError(fanout), false, code);
    assert.equal(custom.shouldRetry(fanout), false, code);
  }
});

test('uncertain outcomes in aggregate and fanout errors prevent custom retries', () => {
  const unknown = { icebergCode: 'FILE_WRITE_STATE_UNKNOWN' };
  const aggregate = new AggregateError([{ code: 'ECONNRESET' }, unknown]);
  const fanout = new SinkFanoutError(new Map([
    ['iceberg', { sink: 'iceberg', confirmed: false, error: aggregate }],
  ]));
  const custom = resolveDestinationRetry({ shouldRetry: () => true });
  assert.equal(isCommitConflict({ status: 409, cause: aggregate }), false);
  assert.equal(isCommitConflict({ status: 409, cause: fanout }), false);
  assert.equal(isRetryableDestinationError(fanout), false);
  assert.equal(custom.shouldRetry(fanout), false);
  const otherBundle = { name: 'SinkFanoutError', statuses: fanout.statuses };
  assert.equal(isRetryableDestinationError(otherBundle), false);
  assert.equal(custom.shouldRetry(otherBundle), false);
  otherBundle.statuses = new Map([
    ['iceberg', { confirmed: false, error: { code: 'ECONNRESET' } }],
  ]);
  assert.equal(isRetryableDestinationError(otherBundle), true);
  const circular = { status: 503 };
  circular.cause = circular;
  assert.equal(isRetryableDestinationError(circular), true);
});

test('uncertain writes cannot be marked as poison and skipped', async () => {
  const source = { topic: 'orders', groupId: 'group', topicIdentity: 'identity' };
  const checkpoint = { sink: 'iceberg', nextOffsets: new Map(), writerEpoch: 0n, initialized: true };
  let writes = 0;
  let decisions = 0;
  const failure = Object.assign(new Error('response lost'), { icebergCode: 'COMMIT_STATE_UNKNOWN' });
  const sink = new KafkaLakehouseSink(source, [{
    adapter: {
      name: 'iceberg',
      async checkpoint() { return checkpoint; },
      async writeBatch() { writes += 1; throw failure; },
    },
    mapRecord() { return { id: 1 }; },
  }], { onPoisonBatch() { decisions += 1; return 'skip'; } });

  await assert.rejects(
    sink.processBatch([{ topic: 'orders', partition: 0, offset: 0n, value: {} }]),
    (error) => error instanceof SinkFanoutError && error.statuses.get('iceberg').error === failure,
  );
  assert.equal(writes, 1);
  assert.equal(decisions, 0);
});

async function assertRejectedCheckpoint(change, code) {
  const source = { topic: 'orders', groupId: 'group', topicIdentity: 'new' };
  const current = { sink: 'orders', topicIdentity: 'new', nextOffsets: new Map(), writerEpoch: 0n, initialized: true };
  const stale = { ...current, ...change, nextOffsets: new Map([[0, 100n]]) };
  for (const phase of ['read', 'write', 'recovery']) {
    let writes = 0;
    let decisions = 0;
    const sink = new KafkaLakehouseSink(source, [{
      adapter: {
        name: 'orders',
        async checkpoint() { return phase === 'read' || writes ? stale : current; },
        async writeBatch() {
          writes++;
          if (phase === 'recovery') throw Object.assign(new Error('timeout'), { code: 'ETIMEDOUT' });
          return { checkpoint: stale, insertedRows: 1, commitId: '1' };
        },
      },
      mapRecord() { return { id: 1 }; },
    }], { onPoisonBatch() { decisions++; return 'skip'; } });
    if (phase === 'read') {
      await assert.rejects(sink.checkpoints(), { code });
      await assert.rejects(sink.processBatch([]), { code });
    }
    const retry = resolveDestinationRetry({ shouldRetry: () => true });
    await assert.rejects(sink.processBatch([{ topic: 'orders', partition: 0, offset: 0n, value: {} }]), (error) => {
      assert.ok(error instanceof SinkFanoutError);
      const status = error.statuses.get('orders');
      assert.equal(status.confirmed, false);
      assert.equal(phase === 'recovery' ? status.error.errors[1].code : status.error.code, code);
      assert.equal(status.checkpoint, phase === 'read' ? undefined : current);
      assert.equal(status.lagByPartition.get(0), 1n);
      assert.equal(retry.shouldRetry(error), false);
      return true;
    });
    assert.equal(writes, phase === 'read' ? 0 : 1);
    assert.equal(decisions, 0);
  }
}

test('a stale destination checkpoint never confirms progress or triggers quarantine', async () => {
  await assertRejectedCheckpoint({ topicIdentity: 'old' }, 'TOPIC_RECREATED');
  await assertRejectedCheckpoint({ sink: 'another-table' }, 'CHECKPOINT_SINK_MISMATCH');
});

test('a fresh adapter lookup can confirm legacy checkpoints without a topic identity', async () => {
  const current = { sink: 'legacy', nextOffsets: new Map([[0, 1n]]), writerEpoch: 0n, initialized: true };
  let reads = 0;
  const sink = new KafkaLakehouseSink({ topic: 'orders', groupId: 'group', topicIdentity: 'new' }, [{
    adapter: { name: 'legacy', async checkpoint() { reads++; return current; } },
    mapRecord() { assert.fail('a durable replay needs no mapping'); },
  }]);
  const cached = new Map([['legacy', { ...current, nextOffsets: new Map([[0, 100n]]) }]]);
  const result = await sink.processBatch([{ topic: 'orders', partition: 0, offset: 0n, value: {} }],
    { checkpoints: cached });
  assert.equal(reads, 1);
  assert.equal(result.safeOffsets.get(0), 1n);
});

test('a checkpoint error during mapping takes priority over other rows and destinations', async () => {
  const retry = resolveDestinationRetry({ shouldRetry: () => true });
  const source = { topic: 'orders', groupId: 'group', topicIdentity: 'new' };
  const poison = new Error('malformed row');
  const reset = new Error('source changed', { cause: new KafkaLakehouseError('TOPIC_RECREATED', 'new topic') });
  let writes = 0;
  let decisions = 0;
  const sinks = ['first', 'second'].map((name) => ({
    adapter: {
      name,
      async checkpoint() {
        return { sink: name, topicIdentity: 'new', nextOffsets: new Map(), writerEpoch: 0n, initialized: false };
      },
      async writeBatch() { writes++; throw new Error('unexpected write'); },
    },
    mapRecord(record) {
      if (name === 'second' && record.offset === 1n) throw reset;
      throw poison;
    },
  }));
  const sink = new KafkaLakehouseSink(source, sinks, { onPoisonBatch() { decisions++; return 'skip'; } });
  const records = [0n, 1n, 2n].map((offset) => ({ topic: 'orders', partition: 0, offset, value: {} }));
  await assert.rejects(sink.processBatch(records), (error) => {
    assert.ok(error instanceof SinkFanoutError);
    assert.equal(error.statuses.get('first').error, poison);
    assert.equal(error.statuses.get('second').error, reset);
    assert.equal(retry.shouldRetry(error), false);
    return true;
  });
  assert.equal(decisions, 0);
  assert.equal(writes, 0);
});

test('a failed verification read can stop both quarantine and conflict retries', async () => {
  for (const code of [
    'OFFSET_REGRESSION', 'COMMIT_STATE_UNKNOWN', 'FILE_WRITE_STATE_UNKNOWN', 'CHECKPOINT_EXPIRED', 'ABORT_ERR',
  ]) {
    let writes = 0;
    let decisions = 0;
    const checkpoint = { sink: 'orders', nextOffsets: new Map(), writerEpoch: 0n, initialized: true };
    const timeout = Object.assign(new Error('timeout'), { code: 'ETIMEDOUT' });
    const verification = new Error('refresh failed', { cause: { code } });
    const sink = new KafkaLakehouseSink({ topic: 'orders', groupId: 'group', topicIdentity: 'new' }, [{
      adapter: {
        name: 'orders',
        async checkpoint() {
          if (writes) throw verification;
          return checkpoint;
        },
        async writeBatch() { writes++; throw timeout; },
      },
      mapRecord() { return {}; },
    }], { onPoisonBatch() { decisions++; return 'skip'; } });
    const retry = resolveDestinationRetry({ shouldRetry: () => true });
    await assert.rejects(sink.processBatch([{ topic: 'orders', partition: 0, offset: 0n, value: {} }]), (error) => {
      assert.ok(error instanceof SinkFanoutError);
      assert.deepEqual(error.statuses.get('orders').error.errors, [timeout, verification]);
      assert.equal(error.statuses.get('orders').checkpoint, checkpoint);
      assert.equal(retry.shouldRetry(error), false);
      return true;
    });
    assert.equal(writes, 1);
    assert.equal(decisions, 0);
  }
});

test('conflict retries stop for wrapped topic, sink and offset mismatches', () => {
  for (const code of ['TOPIC_RECREATED', 'CHECKPOINT_SINK_MISMATCH', 'OFFSET_REGRESSION']) {
    const cause = new AggregateError([new Error('timeout'), new KafkaLakehouseError(code, 'checkpoint changed')]);
    assert.equal(isCommitConflict({ status: 409, cause }), false);
    assert.equal(isCommitConflict({ deltaCode: 'DELTA_COMMIT_CONFLICT', cause }), false);
  }
});
