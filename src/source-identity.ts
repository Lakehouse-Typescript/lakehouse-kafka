import { KafkaLakehouseError } from './errors.js';
import { offsetBigInt } from './offset-utils.js';
import type {
  ResolvedKafkaSource,
  SinkCheckpoint,
  TopicResetApproval,
} from './types.js';

export const SNAPSHOT_CHECKPOINT_PREFIX = 'kafka.lakehouse-ts.v1.';
export const DELTA_APP_ID_PREFIX = 'kafka-lakehouse-ts-v1|';

export async function resolveSource(source: {
  readonly topic: string;
  readonly groupId: string;
  readonly topicIdentity: string | (() => string | Promise<string>);
  readonly sourceId?: string;
}): Promise<ResolvedKafkaSource> {
  if (!source.topic || !source.groupId) {
    throw new KafkaLakehouseError(
      'INVALID_ARGUMENT',
      'Kafka topic and consumer group ID are required',
    );
  }
  const topicIdentity = typeof source.topicIdentity === 'function'
    ? await source.topicIdentity()
    : source.topicIdentity;
  if (typeof topicIdentity !== 'string' || topicIdentity.length === 0) {
    throw new KafkaLakehouseError(
      'INVALID_ARGUMENT',
      'A non-empty topicIdentity is required for topic recreation detection',
    );
  }
  if (source.sourceId !== undefined &&
    (typeof source.sourceId !== 'string' || source.sourceId.trim().length === 0)) {
    throw new KafkaLakehouseError('INVALID_ARGUMENT', 'A non-empty sourceId is required');
  }
  const legacySourceId = `${source.groupId}\u0000${source.topic}`;
  const sourceId = source.sourceId ?? source.topic;
  return {
    topic: source.topic,
    groupId: source.groupId,
    topicIdentity,
    sourceId,
    ...(sourceId !== legacySourceId && { legacySourceId }),
  };
}

export function encodeSegment(value: string): string {
  return encodeURIComponent(value);
}

export function icebergCheckpointKey(source: ResolvedKafkaSource): string {
  return `${SNAPSHOT_CHECKPOINT_PREFIX}${encodeSegment(source.sourceId)}`;
}

export function icebergTableCheckpointKey(
  source: ResolvedKafkaSource,
  branch: string,
): string {
  return `${icebergCheckpointKey(source)}.branch.${encodeSegment(branch)}`;
}

export function legacyIcebergCheckpointKey(source: ResolvedKafkaSource): string | undefined {
  return source.legacySourceId === undefined
    ? undefined
    : `${SNAPSHOT_CHECKPOINT_PREFIX}${encodeSegment(source.legacySourceId)}`;
}

export function deltaSourcePrefix(source: ResolvedKafkaSource): string {
  return `${DELTA_APP_ID_PREFIX}${encodeSegment(source.sourceId)}|`;
}

export function legacyDeltaSourcePrefix(source: ResolvedKafkaSource): string | undefined {
  return source.legacySourceId === undefined
    ? undefined
    : `${DELTA_APP_ID_PREFIX}${encodeSegment(source.legacySourceId)}|`;
}

export function deltaIdentityPrefix(source: ResolvedKafkaSource): string {
  return `${deltaSourcePrefix(source)}${encodeSegment(source.topicIdentity)}|`;
}

export function deltaAppId(
  source: ResolvedKafkaSource,
  writerEpoch: bigint,
  partition: number,
): string {
  return `${deltaIdentityPrefix(source)}e|${writerEpoch}|p|${partition}`;
}

export function parseDeltaAppId(
  prefix: string,
  appId: string,
): { readonly topicIdentity: string; readonly writerEpoch: bigint; readonly partition: number } | undefined {
  if (!appId.startsWith(prefix)) {
    return undefined;
  }
  // Match the writer's decimal tokens before conversion. Number('') and
  // BigInt('') both yield zero, which could acknowledge another partition.
  const match = /^([^|]+)\|e\|(0|[1-9]\d*)\|p\|(0|[1-9]\d*)$/u.exec(appId.slice(prefix.length));
  if (!match) {
    return undefined;
  }
  try {
    const topicIdentity = decodeURIComponent(match[1]!);
    const writerEpoch = BigInt(match[2]!);
    const partition = Number(match[3]);
    if (!Number.isSafeInteger(partition)) {
      return undefined;
    }
    return { topicIdentity, writerEpoch, partition };
  } catch {
    return undefined;
  }
}

export function deterministicCommitId(
  source: ResolvedKafkaSource,
  records: readonly { readonly partition: number; readonly offset: string | number | bigint }[],
): string {
  const ranges = new Map<number, { first: bigint; last: bigint }>();
  for (const record of records) {
    const offset = offsetBigInt(record.offset);
    const range = ranges.get(record.partition);
    if (!range) {
      ranges.set(record.partition, { first: offset, last: offset });
    } else {
      if (offset < range.first) {
        range.first = offset;
      }
      if (offset > range.last) {
        range.last = offset;
      }
    }
  }
  const suffix = [...ranges].sort(([left], [right]) => left - right)
    .map(([partition, range]) => `${partition}:${range.first}-${range.last}`)
    .join(',');
  return `${encodeSegment(source.sourceId)}|${encodeSegment(source.topicIdentity)}|${suffix || 'empty'}`;
}

export async function checkTopicIdentity(
  checkpoint: SinkCheckpoint,
  currentIdentity: string,
  approve?: TopicResetApproval,
): Promise<boolean> {
  const previousIdentity = checkpoint.topicIdentity;
  if (previousIdentity === undefined || previousIdentity === currentIdentity) {
    return false;
  }
  if (!approve || !(await approve(previousIdentity, currentIdentity))) {
    throw new KafkaLakehouseError(
      'TOPIC_RECREATED',
      `Topic identity changed from ${previousIdentity} to ${currentIdentity}; ` +
        'an operator must explicitly approve the offset reset',
    );
  }
  return true;
}
