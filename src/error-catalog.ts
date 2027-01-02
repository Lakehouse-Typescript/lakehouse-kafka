import { KafkaLakehouseError } from './error-definitions.js';

export { SinkFanoutError, isSinkFanoutError } from './error-definitions.js';
export { KafkaLakehouseError, errorCode, getSinkErrorCode } from './error-definitions.js';
export type { SinkErrorCode } from './error-definitions.js';

/** Match KafkaLakehouseError and optionally narrow its code. */
export function isKafkaLakehouseError<Code extends KafkaLakehouseError['code']>(
  error: unknown, code: Code, ...others: Code[]
): error is KafkaLakehouseError & { readonly code: Code };
export function isKafkaLakehouseError(
  error: unknown, ...codes: KafkaLakehouseError['code'][]
): error is KafkaLakehouseError;
export function isKafkaLakehouseError(
  error: unknown, ...codes: KafkaLakehouseError['code'][]
): error is KafkaLakehouseError {
  return error instanceof KafkaLakehouseError &&
    (codes.length === 0 || codes.includes(error.code));
}
