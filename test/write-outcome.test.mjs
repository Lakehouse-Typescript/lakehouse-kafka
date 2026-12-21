import assert from 'node:assert/strict';
import test from 'node:test';
import { isRetryableDestinationError, resolveDestinationRetry } from '../dist/destination-retry.js';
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
