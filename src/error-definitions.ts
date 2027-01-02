import type { SinkProgress } from './coordinator.js';

const sinkErrorCodes = {
  INVALID_ARGUMENT: true,
  INVALID_CHECKPOINT: true,
  CHECKPOINT_SINK_MISMATCH: true,
  OFFSET_REGRESSION: true,
  OFFSET_GAP: true,
  PARTITION_BUSY: true,
  TOPIC_RECREATED: true,
  WRITER_FENCED: true,
  CHECKPOINT_EXPIRED: true,
  COMMIT_CONFLICT: true,
  BROKER_OFFSET_AHEAD: true,
  BROKER_OFFSET_BEHIND: true,
  DELTA_TRANSACTION_RETENTION: true,
  OFFSET_RETENTION_GAP: true,
  SINK_COMMIT_FAILED: true,
  TABLE_REPLACED: true,
  UNINITIALIZED_TABLE: true,
};

export type SinkErrorCode = keyof typeof sinkErrorCodes;

export class KafkaLakehouseError extends Error {
  readonly code: SinkErrorCode;

  constructor(code: SinkErrorCode, message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = 'KafkaLakehouseError';
    this.code = code;
  }
}

export function errorCode(error: unknown): string | undefined {
  if (typeof error !== 'object' || error === null || !('code' in error)) {
    return undefined;
  }
  return typeof error.code === 'string' ? error.code : undefined;
}

/** Reads a recognized sink code across package boundaries. */
export function getSinkErrorCode(error: unknown): SinkErrorCode | undefined {
  if (typeof error !== 'object' || error === null) return;
  try {
    const code: unknown = Object.getOwnPropertyDescriptor(error, 'code')?.value;
    if (typeof code === 'string' && Object.hasOwn(sinkErrorCodes, code)) {
      return code as SinkErrorCode;
    }
  } catch {
    // A thrown proxy may reject property inspection.
  }
}

export class SinkFanoutError extends KafkaLakehouseError {
  readonly statuses: ReadonlyMap<string, SinkProgress>;

  constructor(
    statuses: ReadonlyMap<string, SinkProgress>,
    options?: ErrorOptions,
  ) {
    const failed = unconfirmedProgress(statuses).map(({ sink }) => sink);
    super(
      'SINK_COMMIT_FAILED',
      `Kafka batch was not confirmed by every sink: ${failed.join(', ')}`,
      options,
    );
    this.name = 'SinkFanoutError';
    this.statuses = statuses;
  }
}

export function unconfirmedProgress(
  statuses: ReadonlyMap<string, SinkProgress>,
): SinkProgress[] {
  return [...statuses.values()].filter(({ confirmed }) => !confirmed);
}

export function isSinkFanoutError<Value extends SinkFanoutError['code']>(
  error: unknown, code: Value, ...others: Value[]
): error is SinkFanoutError & { readonly code: Value };
export function isSinkFanoutError(error: unknown, ...codes: SinkFanoutError['code'][]): error is SinkFanoutError;
export function isSinkFanoutError(error: unknown, ...codes: SinkFanoutError['code'][]): error is SinkFanoutError {
  return error instanceof SinkFanoutError &&
    (codes.length === 0 || codes.includes(error.code));
}
