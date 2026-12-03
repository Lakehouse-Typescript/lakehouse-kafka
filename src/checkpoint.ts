import { KafkaLakehouseError } from './errors.js';
import type {
  IcebergMetadataLike,
  IcebergSnapshotLike,
  ResolvedKafkaSource,
  SinkCheckpoint,
  TopicResetApproval,
} from './types.js';

export const SNAPSHOT_CHECKPOINT_PREFIX = 'kafka.lakehouse-ts.v1.';
export const DELTA_APP_ID_PREFIX = 'kafka-lakehouse-ts-v1|';

export interface PersistedCheckpoint {
  readonly topicIdentity: string;
  readonly nextOffsets: Readonly<Record<string, string>>;
  readonly writerEpoch: string;
  readonly commitId: string;
}

export function offsetBigInt(value: string | number | bigint): bigint {
  if (typeof value === 'number' && !Number.isSafeInteger(value)) {
    throw new KafkaLakehouseError(
      'INVALID_ARGUMENT',
      `Kafka offset must be a safe integer when provided as a number: ${String(value)}`,
    );
  }
  try {
    const offset = BigInt(value);
    if (offset < 0n) {
      throw new Error('negative');
    }
    return offset;
  } catch (cause) {
    throw new KafkaLakehouseError(
      'INVALID_ARGUMENT',
      `Kafka offset must be a non-negative integer: ${String(value)}`,
      { cause },
    );
  }
}

function snapshotIdBigInt(value: string | number | bigint, message: string): bigint {
  try {
    if (typeof value === 'number' && !Number.isSafeInteger(value)) {
      throw new Error('unsafe integer');
    }
    const id = BigInt(value);
    if (id < 0n) {
      throw new Error('negative snapshot ID');
    }
    return id;
  } catch (cause) {
    throw new KafkaLakehouseError('INVALID_CHECKPOINT', message, { cause });
  }
}

export function offsetPartition(value: number): void {
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new KafkaLakehouseError(
      'INVALID_ARGUMENT',
      `Kafka partition must be a non-negative integer: ${value}`,
    );
  }
}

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
  const remainder = appId.slice(prefix.length);
  const parts = remainder.split('|');
  if (parts.length !== 5 || parts[1] !== 'e' || parts[3] !== 'p') {
    return undefined;
  }
  try {
    const topicIdentity = decodeURIComponent(parts[0]!);
    const writerEpoch = BigInt(parts[2]!);
    const partition = Number(parts[4]);
    if (writerEpoch < 0n || !Number.isSafeInteger(partition) || partition < 0) {
      return undefined;
    }
    return { topicIdentity, writerEpoch, partition };
  } catch {
    return undefined;
  }
}

export function icebergHead(
  metadata: IcebergMetadataLike,
  branch: string,
): bigint | undefined {
  const value = branch === 'main'
    ? metadata['current-snapshot-id']
    : metadata.refs?.[branch]?.['snapshot-id'];
  if (value === undefined || value === null || value === -1 || value === -1n || value === '-1') {
    return undefined;
  }
  return snapshotIdBigInt(value, `Iceberg branch ${branch} has an invalid snapshot ID`);
}

function parsePersistedCheckpoint(encoded: string, location: string): PersistedCheckpoint {
  try {
    const value: unknown = JSON.parse(encoded);
    if (!value || typeof value !== 'object' || Array.isArray(value)) {
      throw new Error('Malformed checkpoint');
    }
    const candidate = value as Record<string, unknown>;
    if (typeof candidate.topicIdentity !== 'string' || candidate.topicIdentity.length === 0 ||
      typeof candidate.writerEpoch !== 'string' ||
      typeof candidate.commitId !== 'string' ||
      !candidate.nextOffsets || typeof candidate.nextOffsets !== 'object' ||
      Array.isArray(candidate.nextOffsets)) {
      throw new Error('Malformed checkpoint');
    }
    const nextOffsets = candidate.nextOffsets as Record<string, unknown>;
    for (const [partition, offset] of Object.entries(nextOffsets)) {
      if (!/^(0|[1-9]\d*)$/u.test(partition) ||
        !Number.isSafeInteger(Number(partition)) || typeof offset !== 'string' ||
        !/^\d+$/u.test(offset)) {
        throw new Error('Malformed offsets');
      }
    }
    if (!/^\d+$/u.test(candidate.writerEpoch)) {
      throw new Error('Malformed writer epoch');
    }
    return {
      topicIdentity: candidate.topicIdentity,
      nextOffsets: nextOffsets as Record<string, string>,
      writerEpoch: candidate.writerEpoch,
      commitId: candidate.commitId,
    };
  } catch (cause) {
    throw new KafkaLakehouseError(
      'INVALID_CHECKPOINT',
      `Invalid Kafka checkpoint in ${location}`,
      { cause },
    );
  }
}

export function readIcebergCheckpoint(
  metadata: IcebergMetadataLike,
  branch: string,
  key: string,
  propertyKey: string | readonly string[] = key,
  expectedTopicIdentity?: string,
): PersistedCheckpoint | undefined {
  const snapshots = new Map<bigint, IcebergSnapshotLike>();
  for (const snapshot of metadata.snapshots ?? []) {
    const id = snapshotIdBigInt(
      snapshot['snapshot-id'],
      'Iceberg metadata contains an invalid snapshot ID',
    );
    if (snapshots.has(id)) {
      throw new KafkaLakehouseError(
        'INVALID_CHECKPOINT',
        `Iceberg metadata contains duplicate snapshot ID ${id}`,
      );
    }
    snapshots.set(id, snapshot);
  }
  let snapshotId = icebergHead(metadata, branch);
  const visited = new Set<bigint>();
  let expired: KafkaLakehouseError | undefined;
  while (snapshotId !== undefined) {
    if (visited.has(snapshotId)) {
      throw new KafkaLakehouseError(
        'INVALID_CHECKPOINT',
        `Iceberg snapshot ancestry contains a cycle at ${snapshotId}`,
      );
    }
    visited.add(snapshotId);
    const snapshot = snapshots.get(snapshotId);
    if (!snapshot) {
      expired = new KafkaLakehouseError(
        'CHECKPOINT_EXPIRED',
        `Iceberg checkpoint ancestry is missing snapshot ${snapshotId}; ` +
          'retain source checkpoint snapshots or explicitly initialize a new stream',
      );
      break;
    }
    const encoded = snapshot.summary?.[key];
    if (encoded !== undefined) {
      return parsePersistedCheckpoint(encoded, `Iceberg snapshot ${snapshotId}`);
    }
    const parent = snapshot['parent-snapshot-id'];
    if (parent === undefined || parent === null) {
      break;
    }
    snapshotId = snapshotIdBigInt(
      parent,
      `Iceberg snapshot ${snapshotId} has an invalid parent snapshot ID`,
    );
    if (!snapshots.has(snapshotId)) {
      expired = new KafkaLakehouseError(
        'CHECKPOINT_EXPIRED',
        `Iceberg checkpoint ancestry no longer contains parent snapshot ${snapshotId}; ` +
          'retain source checkpoint snapshots or explicitly initialize a new stream',
      );
      break;
    }
  }
  const propertyKeys = typeof propertyKey === 'string' ? [propertyKey] : propertyKey;
  const candidates = propertyKeys.flatMap((candidateKey) => {
    const encoded = metadata.properties?.[candidateKey];
    return encoded === undefined
      ? []
      : [parsePersistedCheckpoint(encoded, `Iceberg table property ${candidateKey}`)];
  });
  const matchingIdentity = expectedTopicIdentity === undefined
    ? []
    : candidates.filter(({ topicIdentity }) => topicIdentity === expectedTopicIdentity);
  const selected = matchingIdentity.length > 0 ? matchingIdentity : candidates;
  if (selected.length > 0) {
    const identities = new Set(selected.map(({ topicIdentity }) => topicIdentity));
    if (identities.size > 1) {
      throw new KafkaLakehouseError(
        'INVALID_CHECKPOINT',
        'Iceberg branch checkpoint properties disagree about topic identity',
      );
    }
    const nextOffsets: Record<string, string> = {};
    let writerEpoch = 0n;
    let commitId = selected[0]!.commitId;
    for (const candidate of selected) {
      const candidateEpoch = BigInt(candidate.writerEpoch);
      if (candidateEpoch > writerEpoch) {
        writerEpoch = candidateEpoch;
        commitId = candidate.commitId;
      }
      for (const [partition, offset] of Object.entries(candidate.nextOffsets)) {
        if (BigInt(offset) > BigInt(nextOffsets[partition] ?? '0')) {
          nextOffsets[partition] = offset;
        }
      }
    }
    return {
      topicIdentity: selected[0]!.topicIdentity,
      nextOffsets,
      writerEpoch: writerEpoch.toString(),
      commitId,
    };
  }
  if (expired) {
    throw expired;
  }
  return undefined;
}

export function checkpointFromPersisted(
  sink: string,
  persisted: PersistedCheckpoint | undefined,
): SinkCheckpoint {
  return {
    sink,
    ...(persisted && { topicIdentity: persisted.topicIdentity }),
    nextOffsets: new Map(
      Object.entries(persisted?.nextOffsets ?? {}).map(([partition, offset]) => [
        Number(partition), BigInt(offset),
      ]),
    ),
    writerEpoch: persisted ? BigInt(persisted.writerEpoch) : 0n,
    initialized: persisted !== undefined,
  };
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

export function mergeNextOffsets(
  current: ReadonlyMap<number, bigint>,
  records: readonly { readonly partition: number; readonly offset: string | number | bigint }[],
): Map<number, bigint> {
  const next = new Map(current);
  for (const record of records) {
    offsetPartition(record.partition);
    const offset = offsetBigInt(record.offset) + 1n;
    if (offset > (next.get(record.partition) ?? 0n)) {
      next.set(record.partition, offset);
    }
  }
  return next;
}

export function recordsAfterCheckpoint<T extends {
  readonly partition: number;
  readonly offset: string | number | bigint;
}>(
  records: readonly T[],
  offsets: ReadonlyMap<number, bigint>,
): T[] {
  return records.filter((record) => {
    offsetPartition(record.partition);
    return offsetBigInt(record.offset) >= (offsets.get(record.partition) ?? 0n);
  });
}

export function sortedOffsetObject(offsets: ReadonlyMap<number, bigint>): Record<string, string> {
  return Object.fromEntries(
    [...offsets].sort(([left], [right]) => left - right)
      .map(([partition, offset]) => [String(partition), offset.toString()]),
  );
}

export function deterministicCommitId(
  source: ResolvedKafkaSource,
  records: readonly { readonly partition: number; readonly offset: string | number | bigint }[],
): string {
  const ranges = new Map<number, { first: bigint; last: bigint }>();
  for (const record of records) {
    const offset = offsetBigInt(record.offset);
    const range = ranges.get(record.partition);
    ranges.set(record.partition, {
      first: range && range.first < offset ? range.first : offset,
      last: range && range.last > offset ? range.last : offset,
    });
  }
  const suffix = [...ranges].sort(([left], [right]) => left - right)
    .map(([partition, range]) => `${partition}:${range.first}-${range.last}`)
    .join(',');
  return `${encodeSegment(source.sourceId)}|${encodeSegment(source.topicIdentity)}|${suffix || 'empty'}`;
}

export function lowestNextOffset(checkpoints: readonly SinkCheckpoint[], partition: number): bigint {
  if (checkpoints.length === 0) {
    return 0n;
  }
  return checkpoints.reduce((minimum, checkpoint) => {
    const next = checkpoint.nextOffsets.get(partition) ?? 0n;
    return next < minimum ? next : minimum;
  }, checkpoints[0]!.nextOffsets.get(partition) ?? 0n);
}
