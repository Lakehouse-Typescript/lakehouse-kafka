import { checkTopicIdentity } from './source-identity.js';
import { KafkaLakehouseError } from './errors.js';
import { errorProperty, hasAbortCause, requiresCheckpointReview } from './write-outcome.js';
import type {
  SinkCheckpoint,
  SourceCheckpointOptions,
  TopicResetApproval,
} from './types.js';

export interface SinkAdapterOptions extends SourceCheckpointOptions {
  readonly conflictRetries?: number;
  readonly initialization?: 'empty-table' | 'allow-existing';
  readonly name?: string;
}

export interface SinkAdapterSettings {
  readonly name: string;
  readonly conflictRetries: number;
}

export function waitForConflictRetry(attempt: number): Promise<void> {
  const ceiling = Math.min(250, 10 * 2 ** Math.min(attempt, 5));
  const delay = Math.floor(ceiling * (0.5 + Math.random() * 0.5));
  return new Promise((resolve) => setTimeout(resolve, delay));
}

export function resolveSinkAdapterSettings(
  options: Pick<SinkAdapterOptions, 'name' | 'conflictRetries'>,
  defaultName: string,
): SinkAdapterSettings {
  const name = options.name ?? defaultName;
  if (name.trim().length === 0) {
    throw new KafkaLakehouseError('INVALID_ARGUMENT', 'Sink name must not be empty');
  }
  const conflictRetries = options.conflictRetries ?? 4;
  if (!Number.isSafeInteger(conflictRetries) || conflictRetries < 0) {
    throw new KafkaLakehouseError(
      'INVALID_ARGUMENT',
      'conflictRetries must be a non-negative integer',
    );
  }
  return { name, conflictRetries };
}

export function topicResetCheckpoint(
  sink: string,
  topicIdentity: string,
  writerEpoch: bigint,
): SinkCheckpoint {
  return {
    sink,
    topicIdentity,
    nextOffsets: new Map(),
    writerEpoch,
    initialized: true,
  };
}

export function assertSinkCheckpointInitialized(
  initialized: boolean,
  hasHistory: boolean,
  initialization: SinkAdapterOptions['initialization'],
  historyDescription: string,
): void {
  if (!initialized && hasHistory && initialization !== 'allow-existing') {
    throw new KafkaLakehouseError(
      'UNINITIALIZED_TABLE',
      `The ${historyDescription} but no Kafka checkpoint; ` +
        'set initialization to allow-existing to start a new source at the configured initial Kafka position',
    );
  }
}

export function normalizeWriterEpoch(value: number | bigint): bigint {
  if (typeof value === 'number' && !Number.isSafeInteger(value)) {
    throw new KafkaLakehouseError(
      'INVALID_ARGUMENT',
      'writerEpoch must be a safe integer or bigint',
    );
  }
  const epoch = BigInt(value);
  if (epoch < 0n) {
    throw new KafkaLakehouseError('INVALID_ARGUMENT', 'writerEpoch must be non-negative');
  }
  return epoch;
}

export function writerEpochError(
  requestedEpoch: bigint,
  latestEpoch: bigint,
): KafkaLakehouseError | undefined {
  if (latestEpoch <= requestedEpoch) {
    return undefined;
  }
  return new KafkaLakehouseError(
    'WRITER_FENCED',
    `Writer epoch ${requestedEpoch} is fenced by epoch ${latestEpoch}`,
  );
}

export function isCommitConflict(error: unknown): boolean {
  if (typeof error !== 'object' || error === null ||
    requiresCheckpointReview(error) || hasAbortCause(error)) {
    return false;
  }
  const codes = ['code', 'deltaCode', 'icebergCode', 'sqlCode']
    .map((key) => errorProperty(error, key))
    .filter((code): code is string => typeof code === 'string');
  if (codes.some((code) => code === 'COMMIT_CONFLICT' || code === 'DELTA_COMMIT_CONFLICT')) {
    return true;
  }
  // A typed 409 can describe a different conflict, such as an existing catalog.
  return codes.length === 0 &&
    (errorProperty(error, 'status') === 409 || errorProperty(error, 'statusCode') === 409);
}

export class TopicIdentityResetGuard {
  private readonly approved = new Set<string>();

  async check(
    checkpoint: SinkCheckpoint,
    currentIdentity: string,
    approval?: TopicResetApproval,
  ): Promise<boolean> {
    const previousIdentity = checkpoint.topicIdentity;
    const key = previousIdentity === undefined
      ? undefined
      : `${previousIdentity}\u0000${currentIdentity}`;
    if (key && this.approved.has(key)) {
      return true;
    }
    const reset = await checkTopicIdentity(checkpoint, currentIdentity, approval);
    if (reset && key) {
      this.approved.add(key);
    }
    return reset;
  }
}
