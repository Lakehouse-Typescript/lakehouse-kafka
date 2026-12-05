import { KafkaLakehouseError } from './errors.js';
import { deduplicateRecordsWithRows } from './batch.js';
import {
  checkpointFromPersisted,
  readIcebergCheckpoint,
} from './iceberg-checkpoint.js';
import { mergeNextOffsets, offsetBigInt, sortedOffsetObject } from './offset-utils.js';
import {
  batchOffsetRanges, isPickedOffset, reconcileOffsetRanges,
} from './iceberg-offset-ranges.js';
import {
  deterministicCommitId,
  icebergCheckpointKey,
  icebergTableCheckpointKey,
  legacyIcebergCheckpointKey,
  resolveSource,
} from './source-identity.js';
import type { PersistedCheckpoint } from './iceberg-checkpoint.js';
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
import { isCommitConflict, normalizeWriterEpoch, TopicIdentityResetGuard } from './sink-utils.js';
import { SKIPPED_ROW } from './skipped-row.js';

export interface IcebergSinkOptions extends SourceCheckpointOptions {
  readonly branch?: string;
  readonly conflictRetries?: number;
  readonly initialization?: 'empty-table' | 'allow-existing';
  readonly name?: string;
}

interface Candidate<Row extends Record<string, unknown>> {
  readonly record: KafkaRecord;
  readonly row: Row | typeof SKIPPED_ROW;
}

function makeCandidates<Row extends Record<string, unknown>>(
  records: readonly KafkaRecord[],
  rows: readonly unknown[],
): Candidate<Row>[] {
  const batch = deduplicateRecordsWithRows<Row>(records, rows);
  return batch.records.map((record, index) => ({ record, row: batch.rows[index]! }));
}

function branchesAtCurrentHead(
  metadata: Parameters<typeof readIcebergCheckpoint>[0],
  branch: string,
): string[] {
  const head = branch === 'main'
    ? metadata['current-snapshot-id']
    : metadata.refs?.[branch]?.['snapshot-id'];
  if (head === undefined || head === null) {
    return [branch];
  }
  const headId = String(head);
  const aliases = Object.entries(metadata.refs ?? {})
    .filter(([, ref]) => String(ref['snapshot-id']) === headId)
    .map(([name]) => name);
  return [...new Set([branch, ...aliases])];
}

function persistedFromMetadata(
  source: ResolvedKafkaSource,
  metadata: Parameters<typeof readIcebergCheckpoint>[0],
  branch: string,
  allowExpired: boolean,
): PersistedCheckpoint | undefined {
  let expired: unknown;
  const currentKey = icebergCheckpointKey(source);
  let current: PersistedCheckpoint | undefined;
  const branches = branchesAtCurrentHead(metadata, branch);
  const legacyKey = legacyIcebergCheckpointKey(source);
  try {
    current = readIcebergCheckpoint(
      metadata,
      branch,
      currentKey,
      branches.map((name) => icebergTableCheckpointKey(source, name)),
      source.topicIdentity,
      legacyKey === undefined ? {} : { alternateKey: legacyKey, requireNative: true },
    );
  } catch (error) {
    if (!(error instanceof KafkaLakehouseError) || error.code !== 'CHECKPOINT_EXPIRED') {
      throw error;
    }
    expired = error;
  }
  if (current) {
    // The new-key checkpoint already incorporated the legacy checkpoint when
    // the source was migrated. Avoid walking expired history to read it again.
    return current;
  }
  if (legacyKey !== undefined) {
    try {
      const legacy = readIcebergCheckpoint(
        metadata,
        branch,
        legacyKey,
        branches.map((name) => `${legacyKey}.branch.${encodeURIComponent(name)}`),
        source.topicIdentity,
        { alternateKey: currentKey },
      );
      if (legacy) {
        return legacy;
      }
    } catch (error) {
      if (!(error instanceof KafkaLakehouseError) || error.code !== 'CHECKPOINT_EXPIRED') {
        throw error;
      }
      expired ??= error;
    }
  }
  if (expired && !allowExpired) {
    throw expired;
  }
  return undefined;
}

function covers(
  checkpoint: SinkCheckpoint,
  records: readonly KafkaRecord[],
): boolean {
  return records.every((record) =>
    (checkpoint.nextOffsets.get(record.partition) ?? 0n) > offsetBigInt(record.offset));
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
  private readonly identityGuard = new TopicIdentityResetGuard();
  private tableUuid: string | undefined;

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
    this.pinTable(metadata);
    const persisted = persistedFromMetadata(
      resolved,
      metadata,
      this.branch,
      this.options.initialization === 'allow-existing',
    );
    if (!persisted && this.hasBranchHistory(metadata) &&
      this.options.initialization !== 'allow-existing') {
      throw new KafkaLakehouseError(
        'UNINITIALIZED_TABLE',
        'The Iceberg branch already has snapshots but no Kafka checkpoint; ' +
          'set initialization to allow-existing to start a new source at the configured initial Kafka position',
      );
    }
    const checkpoint = checkpointFromPersisted(this.name, persisted);
    const reset = await this.identityGuard.check(
      checkpoint,
      resolved.topicIdentity,
      this.options.acceptTopicReset,
    );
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
    const epoch = normalizeWriterEpoch(writerEpoch);
    const candidates = makeCandidates(records, inputRows);
    const commitId = deterministicCommitId(resolved, records);
    let committedCheckpoint: SinkCheckpoint | undefined;

    for (let attempt = 0; ; attempt += 1) {
      committedCheckpoint = undefined;
      let insertedRows = 0;
      try {
        await this.catalog.transaction(
          this.identifier,
          async (transaction: IcebergTransactionLike) => {
            this.pinTable(transaction.table.metadata);
            const persisted = persistedFromMetadata(
              resolved,
              transaction.table.metadata,
              this.branch,
              this.options.initialization === 'allow-existing',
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
            const reset = await this.identityGuard.check(
              previous,
              resolved.topicIdentity,
              this.options.acceptTopicReset,
            );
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
            const newCandidates = reset ? accepted : accepted.filter(({ record }) =>
              !isPickedOffset(previous, record.partition, offsetBigInt(record.offset)));
            if (newCandidates.length === 0) {
              return;
            }
            const nextOffsets = mergeNextOffsets(
              startOffsets,
              newCandidates.map(({ record }) => record),
            );
            const pendingOffsets = reconcileOffsetRanges(nextOffsets, reset ? [] : persisted?.pendingOffsets ?? []);
            const nextCheckpoint: PersistedCheckpoint = {
              topicIdentity: resolved.topicIdentity,
              nextOffsets: sortedOffsetObject(nextOffsets),
              writerEpoch: epoch.toString(),
              commitId,
              ...(pendingOffsets.length > 0 && { pendingOffsets }),
            };
            const acceptedRows = newCandidates
              .filter(({ row }) => row !== SKIPPED_ROW)
              .map(({ row }) => row as Record<string, unknown>);
            await transaction.append(
              acceptedRows,
              {
                ...(this.branch !== 'main' && { branch: this.branch }),
                ...(acceptedRows.length === 0 && { commitEmpty: true }),
                snapshotSummary: {
                  [icebergCheckpointKey(resolved)]: JSON.stringify({
                    ...nextCheckpoint,
                    batchOffsets: batchOffsetRanges(newCandidates.map(({ record }) => record)),
                  }),
                  'kafka.lakehouse-ts.commit-id': commitId,
                  'kafka.lakehouse-ts.writer-epoch': epoch.toString(),
                },
              },
            );
            transaction.updateProperties({
              [icebergTableCheckpointKey(resolved, this.branch)]: JSON.stringify(nextCheckpoint),
            });
            insertedRows = acceptedRows.length;
            committedCheckpoint = checkpointFromPersisted(this.name, nextCheckpoint);
          },
          { retries: 0 },
        );
        // Older Iceberg clients can silently ignore an empty append.
        const verifyEmpty = committedCheckpoint !== undefined && insertedRows === 0;
        const checkpoint = !verifyEmpty && committedCheckpoint
          ? committedCheckpoint
          : await this.checkpoint(resolved);
        if (verifyEmpty && !covers(checkpoint, records)) {
          throw new KafkaLakehouseError(
            'SINK_COMMIT_FAILED',
            'Iceberg did not persist the empty append checkpoint',
          );
        }
        return { checkpoint, insertedRows, commitId };
      } catch (error) {
        if (isCommitConflict(error) && attempt < this.conflictRetries) {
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
  }

  /**
   * Remembers the table UUID this sink first wrote to. A dropped and
   * recreated table under the same name has a new UUID and none of the rows
   * the old checkpoint covers, so writing on would skip them silently.
   */
  private pinTable(metadata: Parameters<typeof readIcebergCheckpoint>[0]): void {
    const uuid = metadata['table-uuid'];
    if (uuid === undefined) {
      return;
    }
    this.tableUuid ??= uuid;
    if (uuid !== this.tableUuid) {
      throw new KafkaLakehouseError(
        'TABLE_REPLACED',
        `Iceberg table ${[...this.identifier.namespace, this.identifier.name].join('.')} ` +
          `was replaced (table UUID ${this.tableUuid} is now ${uuid}); ` +
          'restart the sink to start a new stream into the new table',
      );
    }
  }

  private hasBranchHistory(metadata: Parameters<typeof readIcebergCheckpoint>[0]): boolean {
    const head = this.branch === 'main'
      ? metadata['current-snapshot-id']
      : metadata.refs?.[this.branch]?.['snapshot-id'];
    return head !== undefined && head !== null && head !== -1 && head !== -1n && head !== '-1';
  }

}

export type IcebergSink = IcebergSinkAdapter;
