import { KafkaLakehouseError } from './errors.js';
import {
  assertRecordsMatchTopic,
  deduplicateCandidates,
  type DeduplicatedCandidate,
} from './batch.js';
import {
  checkpointFromPersisted,
  hasIcebergCheckpointProperty,
  icebergHead,
  readIcebergCheckpoint,
} from './iceberg-checkpoint.js';
import { offsetBigInt, sortedOffsetObject } from './offset-utils.js';
import {
  assertCheckpointProgress, batchOffsetRanges, isPickedOffset, reconcileOffsetRanges,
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
  IcebergLocalCatalogLike,
  IcebergLocalTableLike,
  IcebergTableIdentifier,
  IcebergTransactionLike,
  KafkaRecord,
  ResolvedKafkaSource,
  SinkCheckpoint,
} from './types.js';
import {
  isCommitConflict,
  normalizeWriterEpoch,
  resolveSinkAdapterSettings,
  assertSinkCheckpointInitialized,
  type SinkAdapterOptions,
  topicResetCheckpoint,
  TopicIdentityResetGuard,
  waitForConflictRetry,
  writerEpochError,
} from './sink-utils.js';
import { SKIPPED_ROW } from './skipped-row.js';
import { hasWriteOutcome } from './write-outcome.js';
import { CommitVerification, verificationTimeout } from './commit-verification.js';

export interface IcebergSinkOptions extends SinkAdapterOptions {
  readonly branch?: string;
  /** Shared time for receipt and checkpoint checks after publication. Defaults to 5000 ms. */
  readonly verificationTimeoutMs?: number;
}

export function localTransaction(initial: IcebergLocalTableLike): IcebergTransactionLike {
  let table = initial;
  return {
    get table() { return table; },
    async append(rows, options) { table = await table.append(rows, options); },
    async updateProperties(updates, removals) {
      table = await table.updateProperties(updates, removals);
    },
  };
}

function normalizeCatalog(catalog: IcebergCatalogLike | IcebergLocalCatalogLike): IcebergCatalogLike {
  if ('loadTableMetadata' in catalog) return catalog;
  return {
    async loadTableMetadata(identifier) {
      const table = await catalog.loadTable(identifier);
      return { metadata: table.metadata };
    },
    async transaction(identifier, work) {
      return catalog.transaction([identifier], async (transaction) => {
        await work(localTransaction(transaction.table(identifier)));
      });
    },
  };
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
  const properties = branches.map((name) => icebergTableCheckpointKey(source, name));
  const legacyProperties = legacyKey === undefined ? [] :
    branches.map((name) => `${legacyKey}.branch.${encodeURIComponent(name)}`);
  try {
    current = readIcebergCheckpoint(
      metadata,
      branch,
      currentKey,
      properties,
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
        legacyProperties,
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
  // An expired link may hide a promotion from a branch that has since
  // disappeared. Its marker still identifies an established stream.
  if (expired && (!allowExpired || hasIcebergCheckpointProperty(metadata, currentKey) ||
    (legacyKey !== undefined && hasIcebergCheckpointProperty(metadata, legacyKey)))) {
    throw expired;
  }
  return undefined;
}

export function covers(
  checkpoint: SinkCheckpoint,
  records: readonly KafkaRecord[],
): boolean {
  return records.every((record) =>
    (checkpoint.nextOffsets.get(record.partition) ?? 0n) > offsetBigInt(record.offset));
}

/** Appends Kafka rows and their offset checkpoint in one Iceberg snapshot. */
export class IcebergSinkAdapter {
  readonly name: string;
  readonly revalidateOnReplay = true;

  private readonly branch: string;
  private readonly conflictRetries: number;
  private readonly verificationTimeoutMs: number;
  private readonly identityGuard = new TopicIdentityResetGuard();
  private readonly observed = new Map<string, SinkCheckpoint>();
  private tableUuid: string | undefined;
  private readonly catalog: IcebergCatalogLike;
  private readonly identifier: IcebergTableIdentifier;

  constructor(
    catalog: IcebergCatalogLike | IcebergLocalCatalogLike,
    identifier: IcebergTableIdentifier,
    private readonly source: Parameters<typeof resolveSource>[0],
    private readonly options: IcebergSinkOptions = {},
  ) {
    this.catalog = normalizeCatalog(catalog);
    this.identifier = { namespace: [...identifier.namespace], name: identifier.name };
    const settings = resolveSinkAdapterSettings(options, 'iceberg');
    this.name = settings.name;
    this.branch = options.branch ?? 'main';
    this.conflictRetries = settings.conflictRetries;
    this.verificationTimeoutMs = verificationTimeout(options.verificationTimeoutMs);
  }

  async resolvedSource(): Promise<ResolvedKafkaSource> {
    return resolveSource(this.source);
  }

  async checkpoint(source?: ResolvedKafkaSource): Promise<SinkCheckpoint> {
    return (await this.readPoint(source)).checkpoint;
  }

  /** @internal Read the selected branch head and its checkpoint from one metadata response. */
  async readPoint(source?: ResolvedKafkaSource, signal?: AbortSignal) {
    const resolved = source ?? await this.resolvedSource();
    const { metadata } = await this.catalog.loadTableMetadata(this.identifier, signal && { signal });
    signal?.throwIfAborted();
    const { checkpoint } = await this.checkpointStateForMetadata(resolved, metadata);
    return { source: resolved, checkpoint, snapshotId: icebergHead(metadata, this.branch), tableUuid: metadata['table-uuid'] };
  }

  /** @internal Remember a durable read or a published transaction, never its draft. */
  confirmCheckpoint(source: ResolvedKafkaSource, checkpoint: SinkCheckpoint): void {
    const stream = JSON.stringify([source.sourceId, source.topicIdentity]);
    const previous = this.observed.get(stream);
    if (previous) assertCheckpointProgress(previous, checkpoint);
    // The caller owns the returned maps, including the nested cherry-pick ranges.
    if (checkpoint.initialized) this.observed.set(stream, structuredClone(checkpoint));
  }

  private async checkpointStateForMetadata(
    source: ResolvedKafkaSource,
    metadata: Parameters<typeof readIcebergCheckpoint>[0],
  ): Promise<{
    readonly persisted: PersistedCheckpoint | undefined;
    readonly checkpoint: SinkCheckpoint;
    readonly reset: boolean;
  }> {
    this.pinTable(metadata);
    const persisted = persistedFromMetadata(
      source,
      metadata,
      this.branch,
      this.options.initialization === 'allow-existing',
    );
    const stored = checkpointFromPersisted(this.name, persisted);
    const reset = await this.identityGuard.check(
      stored,
      source.topicIdentity,
      this.options.acceptTopicReset,
    );
    const checkpoint = reset
      ? topicResetCheckpoint(this.name, source.topicIdentity, stored.writerEpoch)
      : stored;
    this.confirmCheckpoint(source, checkpoint);
    assertSinkCheckpointInitialized(
      persisted !== undefined,
      this.hasBranchHistory(metadata),
      this.options.initialization,
      'Iceberg branch already has snapshots',
    );
    return { persisted, checkpoint, reset };
  }

  /** @internal Stage this table in the caller's transaction without publishing it. */
  async stageBatch(
    transaction: IcebergTransactionLike,
    candidates: readonly DeduplicatedCandidate<Record<string, unknown>>[],
    epoch: bigint,
    resolved: ResolvedKafkaSource,
    commitId: string,
    mode: 'single' | 'atomic',
    mappedFrom?: SinkCheckpoint,
  ): Promise<CommitResult & { readonly changed: boolean }> {
    const { persisted, checkpoint: previous, reset } = await this.checkpointStateForMetadata(
      resolved,
      transaction.table.metadata,
    );
    const fenceError = writerEpochError(epoch, previous.writerEpoch);
    if (fenceError) {
      throw fenceError;
    }
    const startOffsets = previous.nextOffsets;
    // The coordinator omits fully covered partitions from the write candidates.
    if (mappedFrom) assertCheckpointProgress(mappedFrom, previous);
    const acceptedRows: Record<string, unknown>[] = [];
    const acceptedRecords: KafkaRecord[] = [];
    const nextOffsets = new Map(startOffsets);
    for (const { record, row } of candidates) {
      const { partition } = record;
      const offset = offsetBigInt(record.offset);
      if (offset < (startOffsets.get(partition) ?? 0n) || isPickedOffset(previous, partition, offset)) {
        continue;
      }
      if (offset >= (nextOffsets.get(partition) ?? 0n)) {
        nextOffsets.set(partition, offset + 1n);
      }
      acceptedRecords.push(record);
      if (row !== SKIPPED_ROW) {
        acceptedRows.push(row);
      }
    }
    if (acceptedRecords.length === 0) {
      return { checkpoint: previous, insertedRows: 0, commitId, changed: false };
    }
    const pendingOffsets = reconcileOffsetRanges(nextOffsets, reset ? [] : persisted?.pendingOffsets ?? []);
    const nextCheckpoint: PersistedCheckpoint = {
      topicIdentity: resolved.topicIdentity,
      nextOffsets: sortedOffsetObject(nextOffsets),
      writerEpoch: epoch.toString(),
      commitId,
      ...(pendingOffsets.length > 0 && { pendingOffsets }),
    };
    const summary = JSON.stringify({
      ...nextCheckpoint,
      batchOffsets: batchOffsetRanges(acceptedRecords),
    });
    const previousHead = icebergHead(transaction.table.metadata, this.branch);
    await transaction.append(
      acceptedRows,
      {
        ...(this.branch !== 'main' && { branch: this.branch }),
        ...(acceptedRows.length === 0 && { commitEmpty: true }),
        snapshotSummary: {
          [icebergCheckpointKey(resolved)]: summary,
          'kafka.lakehouse-ts.commit-id': commitId,
          'kafka.lakehouse-ts.writer-epoch': epoch.toString(),
        },
      },
    );
    // Older clients can expose only the pre-append metadata. Their checkpoint
    // remains readable from the native snapshot while that snapshot is retained.
    const metadata = transaction.table.metadata;
    const head = icebergHead(metadata, this.branch);
    const staged = head !== undefined && head !== previousHead &&
      metadata.snapshots?.some((entry) => BigInt(entry['snapshot-id']) === head &&
        entry.summary?.[icebergCheckpointKey(resolved)] === summary);
    if (mode === 'atomic' && acceptedRows.length === 0 && !staged) {
      throw new KafkaLakehouseError('INVALID_CHECKPOINT', `Missing empty checkpoint for ${this.name}`);
    }
    await transaction.updateProperties({
      [icebergTableCheckpointKey(resolved, this.branch)]: JSON.stringify({
        ...nextCheckpoint,
        ...(staged && { snapshotId: String(head) }),
      }),
    });
    return {
      checkpoint: checkpointFromPersisted(this.name, nextCheckpoint),
      insertedRows: acceptedRows.length,
      commitId,
      changed: true,
    };
  }

  async writeBatch(
    records: readonly KafkaRecord[],
    inputRows: readonly unknown[],
    writerEpoch: number | bigint = 0n,
    source?: ResolvedKafkaSource,
    mappedFrom?: SinkCheckpoint,
  ): Promise<CommitResult> {
    const resolved = source ?? await this.resolvedSource();
    assertRecordsMatchTopic(records, resolved.topic);
    const epoch = normalizeWriterEpoch(writerEpoch);
    const candidates = deduplicateCandidates(records, inputRows);
    const commitId = deterministicCommitId(resolved, records);
    let committedCheckpoint: SinkCheckpoint | undefined;

    for (let attempt = 0; ; attempt += 1) {
      const verification = new CommitVerification(this.verificationTimeoutMs);
      committedCheckpoint = undefined;
      let insertedRows = 0;
      try {
        await this.catalog.transaction(
          this.identifier,
          async (transaction: IcebergTransactionLike) => {
            const staged = await this.stageBatch(
              transaction, candidates, epoch, resolved, commitId, 'single', mappedFrom,
            );
            if (staged.changed) {
              insertedRows = staged.insertedRows;
              committedCheckpoint = staged.checkpoint;
            }
          },
          { retries: 0, verificationSignal: verification.signal },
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
        if (committedCheckpoint && !verifyEmpty) this.confirmCheckpoint(resolved, checkpoint);
        return { checkpoint, insertedRows, commitId };
      } catch (error) {
        if (hasWriteOutcome(error, 'COMMIT_STATE_UNKNOWN')) {
          // A failed verification read must not turn an uncertain write into
          // a retryable read error or make it eligible for onPoisonBatch.
          const checkpoint = await verification.check(async (signal) =>
            (await this.readPoint(resolved, signal)).checkpoint);
          if (checkpoint && covers(checkpoint, records)) {
            return { checkpoint, insertedRows: 0, commitId };
          }
          throw error;
        }
        if (isCommitConflict(error) && attempt < this.conflictRetries) {
          await waitForConflictRetry(attempt);
          continue;
        }
        throw error;
      } finally {
        verification.close();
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
