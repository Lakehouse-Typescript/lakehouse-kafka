export type SinkErrorCode =
  | 'INVALID_ARGUMENT'
  | 'INVALID_CHECKPOINT'
  | 'OFFSET_REGRESSION'
  | 'TOPIC_RECREATED'
  | 'WRITER_FENCED'
  | 'CHECKPOINT_EXPIRED'
  | 'COMMIT_CONFLICT'
  | 'BROKER_OFFSET_AHEAD'
  | 'BROKER_OFFSET_BEHIND'
  | 'DELTA_TRANSACTION_RETENTION'
  | 'OFFSET_RETENTION_GAP'
  | 'SINK_COMMIT_FAILED'
  | 'TABLE_REPLACED'
  | 'UNINITIALIZED_TABLE';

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
