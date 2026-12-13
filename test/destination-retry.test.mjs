import assert from 'node:assert/strict';
import test from 'node:test';
import { SinkFanoutError } from '../dist/coordinator.js';
import { isRetryableDestinationError, resolveDestinationRetry } from '../dist/destination-retry.js';

function codedError(code) {
  return Object.assign(new Error(code), { code });
}

test('destination retry classifies temporary HTTP, network, and service errors', () => {
  for (const status of [408, 409, 425, 429, 500, 502, 503, 504]) {
    assert.equal(isRetryableDestinationError({ status }), true, `HTTP ${status}`);
  }
  for (const status of [400, 401, 404, 501, 505]) {
    assert.equal(isRetryableDestinationError({ status }), false, `HTTP ${status}`);
  }
  for (const code of ['ECONNRESET', 'ETIMEDOUT', 'COMMIT_CONFLICT', 'UNAVAILABLE']) {
    assert.equal(isRetryableDestinationError(codedError(code)), true, code);
  }
  assert.equal(isRetryableDestinationError({ cause: codedError('ECONNRESET') }), true);
});

test('destination retry never repeats aborted or unknown-commit writes', () => {
  const abort = new Error('cancelled');
  abort.name = 'AbortError';
  const unknown = codedError('COMMIT_STATE_UNKNOWN');

  assert.equal(isRetryableDestinationError(abort), false);
  assert.equal(isRetryableDestinationError(unknown), false);
  assert.equal(isRetryableDestinationError({ status: 503, cause: unknown }), false);

  const custom = resolveDestinationRetry({ shouldRetry: () => true });
  assert.equal(custom.shouldRetry({ status: 404 }), true);
  assert.equal(custom.shouldRetry(abort), false);
  assert.equal(custom.shouldRetry(unknown), false);
});

test('fanout retries only when every unconfirmed sink failed temporarily', () => {
  const temporary = new SinkFanoutError(new Map([
    ['iceberg', { sink: 'iceberg', confirmed: true }],
    ['delta', { sink: 'delta', confirmed: false, error: codedError('ECONNRESET') }],
  ]));
  const permanent = new SinkFanoutError(new Map([
    ['iceberg', { sink: 'iceberg', confirmed: true }],
    ['delta', { sink: 'delta', confirmed: false, error: codedError('WRITER_FENCED') }],
  ]));

  assert.equal(isRetryableDestinationError(temporary), true);
  assert.equal(isRetryableDestinationError(permanent), false);
});

test('destination retry validates options and defaults to retrying until shutdown', () => {
  assert.deepEqual(
    (({ maxRetries, initialBackoffMs, maxBackoffMs }) => ({ maxRetries, initialBackoffMs, maxBackoffMs }))(
      resolveDestinationRetry(),
    ),
    { maxRetries: undefined, initialBackoffMs: 500, maxBackoffMs: 30_000 },
  );
  assert.throws(() => resolveDestinationRetry(null), { code: 'INVALID_ARGUMENT' });
  assert.throws(() => resolveDestinationRetry({ maxRetries: -1 }), { code: 'INVALID_ARGUMENT' });
  assert.throws(() => resolveDestinationRetry({ initialBackoffMs: 0 }), { code: 'INVALID_ARGUMENT' });
  assert.throws(() => resolveDestinationRetry({ initialBackoffMs: 10, maxBackoffMs: 9 }),
    { code: 'INVALID_ARGUMENT' });
});
