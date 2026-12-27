import assert from 'node:assert/strict';
import { test } from 'node:test';
import { KafkaLakehouseError, isKafkaLakehouseError } from 'lakehouse-kafka/errors';
import { isKafkaLakehouseError as fromRoot } from 'lakehouse-kafka';

test('KafkaLakehouseError matches by class and code', () => {
  assert.equal(fromRoot, isKafkaLakehouseError);
  const error = new KafkaLakehouseError('OFFSET_RETENTION_GAP', 'Expired offset');
  assert.equal(isKafkaLakehouseError(error, 'other'), false);
  assert.equal(isKafkaLakehouseError(error, 'other', 'OFFSET_RETENTION_GAP'), true);
  assert.ok(isKafkaLakehouseError(error, 'OFFSET_RETENTION_GAP'));
  assert.ok(isKafkaLakehouseError(error));
  assert.equal(isKafkaLakehouseError({ code: 'OFFSET_RETENTION_GAP' }), false);
  assert.equal(isKafkaLakehouseError(null), false);
});
