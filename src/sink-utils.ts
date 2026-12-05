import { checkTopicIdentity } from './source-identity.js';
import { KafkaLakehouseError } from './errors.js';
import type { SinkCheckpoint, TopicResetApproval } from './types.js';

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

export function isCommitConflict(error: unknown): boolean {
  if (typeof error !== 'object' || error === null) {
    return false;
  }
  const value = error as {
    code?: unknown;
    icebergCode?: unknown;
    status?: unknown;
    statusCode?: unknown;
  };
  return value.code === 'COMMIT_CONFLICT' || value.code === 'DELTA_COMMIT_CONFLICT' ||
    value.icebergCode === 'COMMIT_CONFLICT' || value.status === 409 || value.statusCode === 409;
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
