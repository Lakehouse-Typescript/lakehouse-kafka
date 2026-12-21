import assert from 'node:assert/strict';
import test from 'node:test';
import { getSinkErrorCode, KafkaLakehouseError } from '../dist/index.js';
import { errorCode, getSinkErrorCode as fromErrors } from '../dist/error-catalog.js';

test('reads recognized sink codes from errors and other bundles', () => {
  assert.equal(getSinkErrorCode(new KafkaLakehouseError('WRITER_FENCED', 'fenced')), 'WRITER_FENCED');
  assert.equal(getSinkErrorCode({ code: 'COMMIT_CONFLICT' }), 'COMMIT_CONFLICT');
  assert.equal(fromErrors, getSinkErrorCode);
  assert.equal(getSinkErrorCode({ code: 'ECONNRESET' }), undefined);
  assert.equal(getSinkErrorCode(null), undefined);
  assert.equal(getSinkErrorCode(new Proxy({}, { getOwnPropertyDescriptor() { throw new Error(); } })), undefined);
  assert.equal(errorCode({ code: 'ECONNRESET' }), 'ECONNRESET');
});
