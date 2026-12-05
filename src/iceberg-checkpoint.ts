import { KafkaLakehouseError } from './errors.js';
import {
  indexOffsetRanges, parseOffsetRanges, reconcileOffsetRanges,
  type StoredOffsetRange,
} from './iceberg-offset-ranges.js';
import { sortedOffsetObject } from './offset-utils.js';
import type {
  IcebergMetadataLike,
  IcebergSnapshotLike,
  SinkCheckpoint,
} from './types.js';

export interface PersistedCheckpoint {
  readonly topicIdentity: string;
  readonly nextOffsets: Readonly<Record<string, string>>;
  readonly writerEpoch: string;
  readonly commitId: string;
  readonly batchOffsets?: readonly StoredOffsetRange[];
  readonly pendingOffsets?: readonly StoredOffsetRange[];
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
    const batchOffsets = parseOffsetRanges(candidate.batchOffsets);
    const pendingOffsets = parseOffsetRanges(candidate.pendingOffsets);
    return {
      topicIdentity: candidate.topicIdentity,
      nextOffsets: nextOffsets as Record<string, string>,
      writerEpoch: candidate.writerEpoch,
      commitId: candidate.commitId,
      ...(batchOffsets !== undefined && { batchOffsets }),
      ...(pendingOffsets !== undefined && { pendingOffsets }),
    };
  } catch (cause) {
    throw new KafkaLakehouseError(
      'INVALID_CHECKPOINT',
      `Invalid Kafka checkpoint in ${location}`,
      { cause },
    );
  }
}

function checkpointCommitId(
  snapshot: IcebergSnapshotLike | undefined,
  key: string,
): string | undefined {
  const encoded = snapshot?.summary?.[key];
  if (encoded === undefined) {
    return undefined;
  }
  try {
    return parsePersistedCheckpoint(encoded, 'snapshot').commitId;
  } catch {
    return undefined;
  }
}

function cherryPickOrigin(
  pick: IcebergSnapshotLike,
  snapshots: ReadonlyMap<bigint, IcebergSnapshotLike>,
): IcebergSnapshotLike {
  const visited = new Set<bigint>();
  let origin = pick;
  for (;;) {
    const source = origin.summary?.['source-snapshot-id'];
    if (source === undefined) {
      return origin;
    }
    if (!/^\d+$/u.test(source)) {
      throw new KafkaLakehouseError('INVALID_CHECKPOINT', 'Malformed Iceberg cherry-pick source');
    }
    const id = BigInt(source);
    const snapshot = snapshots.get(id);
    if (!snapshot || visited.has(id)) {
      throw new KafkaLakehouseError(
        'INVALID_CHECKPOINT',
        `Cannot verify Kafka offsets from Iceberg cherry-pick source snapshot ${id}`,
      );
    }
    visited.add(id);
    origin = snapshot;
  }
}

interface PickedCheckpoint {
  readonly checkpoint: PersistedCheckpoint;
  readonly hasSourcePrefix: boolean;
}

function pickedCheckpoints(
  picks: readonly [IcebergSnapshotLike, number][],
  snapshots: ReadonlyMap<bigint, IcebergSnapshotLike>,
  ancestry: ReadonlyMap<bigint, number>,
  key: string,
  alternateKey?: string,
): PickedCheckpoint[] {
  const result: PickedCheckpoint[] = [];
  for (const [pick, position] of picks) {
    const origin = cherryPickOrigin(pick, snapshots);
    const encoded = origin.summary?.[key] ??
      (alternateKey === undefined ? undefined : origin.summary?.[alternateKey]);
    if (encoded === undefined) {
      continue;
    }
    const checkpoint = parsePersistedCheckpoint(encoded, `Iceberg cherry-pick source ${origin['snapshot-id']}`);
    const parent = origin['parent-snapshot-id'];
    const parentPosition = parent == null ? undefined : ancestry.get(
      snapshotIdBigInt(parent, 'Invalid parent of Iceberg cherry-pick source'),
    );
    const hasSourcePrefix = parentPosition !== undefined && parentPosition > position;
    if (checkpoint.batchOffsets === undefined && !hasSourcePrefix) {
      throw new KafkaLakehouseError(
        'INVALID_CHECKPOINT',
        `Iceberg cherry-pick source ${origin['snapshot-id']} lacks exact Kafka offsets for a partial promotion`,
      );
    }
    result.push({ checkpoint, hasSourcePrefix });
  }
  return result;
}

export function readIcebergCheckpoint(
  metadata: IcebergMetadataLike,
  branch: string,
  key: string,
  propertyKey: string | readonly string[] = key,
  expectedTopicIdentity?: string,
  pickOptions: { alternateKey?: string; requireNative?: boolean } = {},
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
  const visited = new Map<bigint, number>();
  const picks: [IcebergSnapshotLike, number][] = [];
  // A cumulative table property only belongs to a branch that contains the
  // native checkpoint commit. A cherry-pick copies one snapshot's changes.
  const ancestorCommits = new Set<string>();
  let expired: KafkaLakehouseError | undefined;
  let snapshotCheckpoint: PersistedCheckpoint | undefined;
  while (snapshotId !== undefined) {
    if (visited.has(snapshotId)) {
      throw new KafkaLakehouseError(
        'INVALID_CHECKPOINT',
        `Iceberg snapshot ancestry contains a cycle at ${snapshotId}`,
      );
    }
    const position = visited.size;
    visited.set(snapshotId, position);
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
    if (encoded !== undefined && snapshotCheckpoint === undefined) {
      snapshotCheckpoint = parsePersistedCheckpoint(
        encoded,
        `Iceberg snapshot ${snapshotId}`,
      );
    }
    if (snapshotCheckpoint === undefined && snapshot.summary?.['source-snapshot-id'] !== undefined) {
      picks.push([snapshot, position]);
    }
    const commitId = checkpointCommitId(snapshot, key);
    if (commitId !== undefined) {
      ancestorCommits.add(commitId);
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
  // A table-property checkpoint is rewritten by every sink commit, so it
  // goes stale when the branch moves to other history (a rollback, a
  // replaced ref, a promoted shadow branch). Trust it only when the commit
  // that wrote it is still on the branch, or when that commit's snapshot
  // expired along with the rest of the branch's older history.
  const otherCommits = new Set<string>();
  for (const [id, snapshot] of snapshots) {
    if (!visited.has(id)) {
      const commitId = checkpointCommitId(snapshot, key);
      if (commitId !== undefined && !ancestorCommits.has(commitId)) {
        otherCommits.add(commitId);
      }
    }
  }
  const onBranch = ({ commitId }: PersistedCheckpoint): boolean =>
    ancestorCommits.has(commitId) ||
    (!otherCommits.has(commitId) && snapshotCheckpoint === undefined &&
      expired !== undefined);
  const propertyKeys = typeof propertyKey === 'string' ? [propertyKey] : propertyKey;
  const candidates = propertyKeys.flatMap((candidateKey) => {
    const encoded = metadata.properties?.[candidateKey];
    return encoded === undefined
      ? []
      : [parsePersistedCheckpoint(encoded, `Iceberg table property ${candidateKey}`)];
  }).filter(onBranch);
  const allCandidates = snapshotCheckpoint === undefined
    ? candidates
    : [...candidates, snapshotCheckpoint];
  const matchingIdentity = expectedTopicIdentity === undefined
    ? []
    : allCandidates.filter(({ topicIdentity }) => topicIdentity === expectedTopicIdentity);
  const selected = matchingIdentity.length > 0 ? matchingIdentity : allCandidates;
  // Prefer an existing legacy branch checkpoint to an isolated pick when
  // the source is migrating to a group-independent checkpoint key.
  if (pickOptions.requireNative && selected.length === 0) {
    if (expired) {
      throw expired;
    }
    return undefined;
  }
  const picked = pickedCheckpoints(picks, snapshots, visited, key, pickOptions.alternateKey);
  if (expired && selected.length === 0 && !picked.some(({ hasSourcePrefix }) => hasSourcePrefix)) {
    throw expired;
  }
  const topicIdentity = selected[0]?.topicIdentity ?? picked[0]?.checkpoint.topicIdentity;
  if (topicIdentity !== undefined) {
    if (selected.some((checkpoint) => checkpoint.topicIdentity !== topicIdentity)) {
      throw new KafkaLakehouseError(
        'INVALID_CHECKPOINT',
        'Iceberg branch checkpoint properties disagree about topic identity',
      );
    }
    if (picked.some(({ checkpoint }) => checkpoint.topicIdentity !== topicIdentity)) {
      throw new KafkaLakehouseError(
        'INVALID_CHECKPOINT',
        'Iceberg cherry-pick checkpoints disagree with the branch topic identity',
      );
    }
    const nextOffsets = new Map<number, bigint>();
    const ranges: StoredOffsetRange[] = [];
    let writerEpoch = 0n;
    let commitId = selected[0]?.commitId ?? picked[0]!.checkpoint.commitId;
    const include = (candidate: PersistedCheckpoint, cumulative: boolean) => {
      const candidateEpoch = BigInt(candidate.writerEpoch);
      if (candidateEpoch > writerEpoch) {
        writerEpoch = candidateEpoch;
        commitId = candidate.commitId;
      }
      if (cumulative) {
        for (const [partition, offset] of Object.entries(candidate.nextOffsets)) {
          const part = Number(partition);
          const next = BigInt(offset);
          if (next > (nextOffsets.get(part) ?? 0n)) {
            nextOffsets.set(part, next);
          }
        }
        for (const range of candidate.pendingOffsets ?? []) {
          ranges.push(range);
        }
      } else {
        for (const range of candidate.batchOffsets ?? []) {
          ranges.push(range);
        }
      }
    };
    for (const candidate of selected) {
      include(candidate, true);
    }
    for (const { checkpoint, hasSourcePrefix } of picked) {
      include(checkpoint, hasSourcePrefix);
    }
    const pendingOffsets = reconcileOffsetRanges(nextOffsets, ranges);
    return {
      topicIdentity,
      nextOffsets: sortedOffsetObject(nextOffsets),
      writerEpoch: writerEpoch.toString(),
      commitId,
      ...(pendingOffsets.length > 0 && { pendingOffsets }),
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
    ...(persisted?.pendingOffsets?.length && { pickedOffsets: indexOffsetRanges(persisted.pendingOffsets) }),
    writerEpoch: persisted ? BigInt(persisted.writerEpoch) : 0n,
    initialized: persisted !== undefined,
  };
}
