import { KafkaLakehouseError } from './errors.js';
import { deduplicateRecordsWithRows } from './batch.js';
import {
  checkpointFromPersisted,
  checkTopicIdentity,
  deterministicCommitId,
  icebergCheckpointKey,
  legacyIcebergCheckpointKey,
  mergeNextOffsets,
  offsetBigInt,
  readIcebergCheckpoint,
  resolveSource,
  sortedOffsetObject,
} from './checkpoint.js';
import type { PersistedCheckpoint } from './checkpoint.js';
import type {
  CommitResult,
  IcebergCatalogLike,
  IcebergTableIdentifier,
  IcebergTransactionLike,
  KafkaRecord,
  ResolvedKafkaSource,
  SinkCheckpoint,
  SourceCheckpointOptions,
} from './types.js';

export interface IcebergSinkOptions extends SourceCheckpointOptions {
  readonly branch?: string;
  readonly conflictRetries?: number;
  readonly initialization?: 'empty-table' | 'allow-existing';
  readonly name?: string;
}

interface Candidate<Row extends Record<string, unknown>> {
  readonly record: KafkaRecord;
  readonly row: Row;
}

function makeCandidates<Row extends Record<string, unknown>>(
  records: readonly KafkaRecord[],
  rows: readonly unknown[],
): Candidate<Row>[] {
  const batch = deduplicateRecordsWithRows<Row>(records, rows);
  return batch.records.map((record, index) => ({ record, row: batch.rows[index]! }));
}

function persistedFromMetadata(
  source: ResolvedKafkaSource,
  metadata: Parameters<typeof readIcebergCheckpoint>[0],
  branch: string,
): PersistedCheckpoint | undefined {
  const current = readIcebergCheckpoint(metadata, branch, icebergCheckpointKey(source));
  const legacyKey = legacyIcebergCheckpointKey(source);
  const legacy = legacyKey === undefined
    ? undefined
    : readIcebergCheckpoint(metadata, branch, legacyKey);
  if (!current) {
    return legacy;
  }
  if (!legacy || legacy.topicIdentity !== current.topicIdentity) {
    return current;
  }
  const nextOffsets = { ...current.nextOffsets };
  for (const [partition, offset] of Object.entries(legacy.nextOffsets)) {
    if (BigInt(offset) > BigInt(nextOffsets[partition] ?? '0')) {
      nextOffsets[partition] = offset;
    }
  }
  return {
    ...current,
    nextOffsets,
    writerEpoch: BigInt(legacy.writerEpoch) > BigInt(current.writerEpoch)
      ? legacy.writerEpoch
      : current.writerEpoch,
  };
}

function covers(
  checkpoint: SinkCheckpoint,
  records: readonly KafkaRecord[],
): boolean {
  return records.every((record) =>
    (checkpoint.nextOffsets.get(record.partition) ?? 0n) > offsetBigInt(record.offset));
}

function normalizedEpoch(value: number | bigint): bigint {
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

function isConflict(error: unknown): boolean {
  if (typeof error !== 'object' || error === null) {
    return false;
  }
  const value = error as {
    code?: unknown;
    icebergCode?: unknown;
    status?: unknown;
    statusCode?: unknown;
  };
  return value.code === 'COMMIT_CONFLICT' || value.icebergCode === 'COMMIT_CONFLICT' ||
    value.status === 409 || value.statusCode === 409;
}

function isUnknownCommit(error: unknown): boolean {
  if (typeof error !== 'object' || error === null) {
    return false;
  }
  const value = error as { code?: unknown; icebergCode?: unknown };
  return value.code === 'COMMIT_STATE_UNKNOWN' || value.icebergCode === 'COMMIT_STATE_UNKNOWN';
}

/** Appends Kafka rows and their offset checkpoint in one Iceberg snapshot. */
export class IcebergSinkAdapter {
  readonly name: string;

  private readonly branch: string;
  private readonly conflictRetries: number;
  private readonly approvedResets = new Set<string>();

  constructor(
    private readonly catalog: IcebergCatalogLike,
    private readonly identifier: IcebergTableIdentifier,
    private readonly source: Parameters<typeof resolveSource>[0],
    private readonly options: IcebergSinkOptions = {},
  ) {
    this.name = options.name ?? 'iceberg';
    if (this.name.trim().length === 0) {
      throw new KafkaLakehouseError('INVALID_ARGUMENT', 'Sink name must not be empty');
    }
    this.branch = options.branch ?? 'main';
    this.conflictRetries = options.conflictRetries ?? 4;
    if (!Number.isSafeInteger(this.conflictRetries) || this.conflictRetries < 0) {
      throw new KafkaLakehouseError(
        'INVALID_ARGUMENT',
        'conflictRetries must be a non-negative integer',
      );
    }
  }

  async resolvedSource(): Promise<ResolvedKafkaSource> {
    return resolveSource(this.source);
  }

  async checkpoint(source?: ResolvedKafkaSource): Promise<SinkCheckpoint> {
    const resolved = source ?? await this.resolvedSource();
    const { metadata } = await this.catalog.loadTableMetadata(this.identifier);
    const persisted = persistedFromMetadata(resolved, metadata, this.branch);
    if (!persisted && this.hasBranchHistory(metadata) &&
      this.options.initialization !== 'allow-existing') {
      throw new KafkaLakehouseError(
        'UNINITIALIZED_TABLE',
        'The Iceberg branch already has snapshots but no Kafka checkpoint; ' +
          'set initialization to allow-existing to start a new source at the configured initial Kafka position',
      );
    }
    const checkpoint = checkpointFromPersisted(this.name, persisted);
    const reset = await this.checkIdentity(checkpoint, resolved.topicIdentity);
    if (!reset) {
      return checkpoint;
    }
    return {
      sink: this.name,
      topicIdentity: resolved.topicIdentity,
      nextOffsets: new Map(),
      writerEpoch: checkpoint.writerEpoch,
      initialized: true,
    };
  }

  async writeBatch(
    records: readonly KafkaRecord[],
    inputRows: readonly unknown[],
    writerEpoch: number | bigint = 0n,
    source?: ResolvedKafkaSource,
  ): Promise<CommitResult> {
    const resolved = source ?? await this.resolvedSource();
    const mismatchedTopic = records.find(({ topic }) => topic !== resolved.topic);
    if (mismatchedTopic) {
      throw new KafkaLakehouseError(
        'INVALID_ARGUMENT',
        `Record topic ${mismatchedTopic.topic} does not match source topic ${resolved.topic}`,
      );
    }
    const epoch = normalizedEpoch(writerEpoch);
    const candidates = makeCandidates(records, inputRows);
    const commitId = deterministicCommitId(resolved, records);
    let lastConflict: unknown;
    let committedCheckpoint: SinkCheckpoint | undefined;

    for (let attempt = 0; attempt <= this.conflictRetries; attempt += 1) {
      committedCheckpoint = undefined;
      let insertedRows = 0;
      try {
        await this.catalog.transaction(
          this.identifier,
          async (transaction: IcebergTransactionLike) => {
            const persisted = persistedFromMetadata(
              resolved,
              transaction.table.metadata,
              this.branch,
            );
            if (!persisted && this.hasBranchHistory(transaction.table.metadata) &&
              this.options.initialization !== 'allow-existing') {
              throw new KafkaLakehouseError(
                'UNINITIALIZED_TABLE',
                'The Iceberg branch already has snapshots but no Kafka checkpoint; ' +
                  'set initialization to allow-existing to start a new source at the configured initial Kafka position',
              );
            }
            const previous = checkpointFromPersisted(this.name, persisted);
            const reset = await this.checkIdentity(previous, resolved.topicIdentity);
            if (previous.writerEpoch > epoch) {
              throw new KafkaLakehouseError(
                'WRITER_FENCED',
                `Writer epoch ${epoch} is fenced by epoch ${previous.writerEpoch}`,
              );
            }
            const startOffsets = reset ? new Map<number, bigint>() : previous.nextOffsets;
            const accepted = candidates.filter(({ record }) =>
              offsetBigInt(record.offset) >= (startOffsets.get(record.partition) ?? 0n));
            if (accepted.length === 0) {
              return;
            }
            const nextOffsets = mergeNextOffsets(
              startOffsets,
              accepted.map(({ record }) => record),
            );
            const nextCheckpoint: PersistedCheckpoint = {
              topicIdentity: resolved.topicIdentity,
              nextOffsets: sortedOffsetObject(nextOffsets),
              writerEpoch: epoch.toString(),
              commitId,
            };
            await transaction.append(
              accepted.map(({ row }) => row),
              {
                ...(this.branch !== 'main' && { branch: this.branch }),
                snapshotSummary: {
                  [icebergCheckpointKey(resolved)]: JSON.stringify(nextCheckpoint),
                  'kafka.lakehouse-ts.commit-id': commitId,
                  'kafka.lakehouse-ts.writer-epoch': epoch.toString(),
                },
              },
            );
            insertedRows = accepted.length;
            committedCheckpoint = checkpointFromPersisted(this.name, nextCheckpoint);
          },
          { retries: 0 },
        );
        const checkpoint = committedCheckpoint ?? await this.checkpoint(resolved);
        return { checkpoint, insertedRows, commitId };
      } catch (error) {
        if (isConflict(error) && attempt < this.conflictRetries) {
          lastConflict = error;
          continue;
        }
        if (isUnknownCommit(error)) {
          const checkpoint = await this.checkpoint(resolved);
          if (covers(checkpoint, records)) {
            return { checkpoint, insertedRows: 0, commitId };
          }
        }
        throw error;
      }
    }
    throw new KafkaLakehouseError(
      'COMMIT_CONFLICT',
      `Iceberg commit did not succeed after ${this.conflictRetries + 1} attempts`,
      { cause: lastConflict },
    );
  }

  private hasBranchHistory(metadata: Parameters<typeof readIcebergCheckpoint>[0]): boolean {
    const head = this.branch === 'main'
      ? metadata['current-snapshot-id']
      : metadata.refs?.[this.branch]?.['snapshot-id'];
    return head !== undefined && head !== null && head !== -1 && head !== -1n && head !== '-1';
  }

  private async checkIdentity(
    checkpoint: SinkCheckpoint,
    currentIdentity: string,
  ): Promise<boolean> {
    const previousIdentity = checkpoint.topicIdentity;
    const key = previousIdentity === undefined
      ? undefined
      : `${previousIdentity}\u0000${currentIdentity}`;
    if (key && this.approvedResets.has(key)) {
      return true;
    }
    const reset = await checkTopicIdentity(
      checkpoint,
      currentIdentity,
      this.options.acceptTopicReset,
    );
    if (reset && key) {
      this.approvedResets.add(key);
    }
    return reset;
  }
}

export type IcebergSink = IcebergSinkAdapter;
