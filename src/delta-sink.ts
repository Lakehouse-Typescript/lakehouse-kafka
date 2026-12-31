import { KafkaLakehouseError } from './errors.js';
import { assertRecordsMatchTopic, deduplicateCandidates } from './batch.js';
import type { DeduplicatedCandidate } from './batch.js';
import {
  deltaAppId,
  deltaIdentityPrefix,
  deltaSourcePrefix,
  legacyDeltaSourcePrefix,
  parseDeltaAppId,
  resolveSource,
} from './source-identity.js';
import { assertWriterProgress, offsetBigInt, type WriterProgress } from './offset-utils.js';
import type {
  CommitResult,
  DeltaAppendOptions,
  DeltaTableLike,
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
  writerEpochError,
  waitForConflictRetry,
} from './sink-utils.js';
import { SKIPPED_ROW } from './skipped-row.js';

export interface DeltaSinkOptions extends SinkAdapterOptions {
  readonly name?: NonNullable<SinkAdapterOptions['name']>;
  /** Require this saved Delta metadata.id on startup and every subsequent table handle. */
  readonly expectedTableId?: string;
}

interface VersionState {
  readonly topicIdentity?: string;
  readonly nextOffsets: ReadonlyMap<number, bigint>;
  readonly writerEpoch: bigint;
  readonly initialized: boolean;
}

function versionState<Row extends Record<string, unknown>>(
  table: DeltaTableLike<Row>,
  source: ResolvedKafkaSource,
): VersionState {
  const prefixes = [deltaSourcePrefix(source), legacyDeltaSourcePrefix(source)]
    .filter((prefix): prefix is string => prefix !== undefined);
  const parsed: Array<{
    topicIdentity: string;
    writerEpoch: bigint;
    partition: number;
    nextOffset: bigint;
  }> = [];
  for (const prefix of new Set(prefixes)) {
    const versions = table.transactionVersions(prefix);
    for (const [appId, nextOffset] of versions) {
      const value = parseDeltaAppId(prefix, appId);
      if (!value && (!appId.startsWith(prefix) || !appId.includes('|', prefix.length))) {
        continue;
      }
      if (!value || typeof nextOffset !== 'bigint' || nextOffset < 0n) {
        throw new KafkaLakehouseError(
          'INVALID_CHECKPOINT',
          `Invalid Delta transaction marker for Kafka source ${source.sourceId}. Verify the saved offsets before resuming.`,
        );
      }
      parsed.push({ ...value, nextOffset });
    }
  }
  const nextOffsets = new Map<number, bigint>();
  for (const value of parsed) {
    if (value.topicIdentity !== source.topicIdentity) {
      continue;
    }
    if (value.nextOffset > (nextOffsets.get(value.partition) ?? 0n)) {
      nextOffsets.set(value.partition, value.nextOffset);
    }
  }
  const currentFound = parsed.some(({ topicIdentity }) =>
    topicIdentity === source.topicIdentity);
  const otherIdentities = [...new Set(parsed
    .filter(({ topicIdentity }) => topicIdentity !== source.topicIdentity)
    .map(({ topicIdentity }) => topicIdentity))].sort();
  return {
    ...(currentFound
      ? { topicIdentity: source.topicIdentity }
      : otherIdentities.length > 0 && { topicIdentity: otherIdentities.at(-1)! }),
    nextOffsets,
    initialized: parsed.length > 0,
    writerEpoch: parsed.reduce(
      (maximum, value) => value.writerEpoch > maximum ? value.writerEpoch : maximum,
      0n,
    ),
  };
}

function checkpointFromVersionState(sink: string, state: VersionState): SinkCheckpoint {
  return {
    sink,
    ...(state.topicIdentity && { topicIdentity: state.topicIdentity }),
    nextOffsets: state.nextOffsets,
    writerEpoch: state.writerEpoch,
    initialized: state.initialized,
  };
}

type PartitionBatch<Row extends Record<string, unknown>> =
  readonly [partition: number, candidates: readonly DeduplicatedCandidate<Row>[]];

function collectPending<Row extends Record<string, unknown>>(
  candidates: readonly DeduplicatedCandidate<Row>[],
  previousOffset: bigint,
  rows: Row[],
): bigint {
  let highest = previousOffset - 1n;
  for (const { record, row } of candidates) {
    const offset = offsetBigInt(record.offset);
    // Compare with durable progress, not the high watermark of an unordered batch.
    if (offset < previousOffset) { continue; }
    if (offset > highest) { highest = offset; }
    if (row !== SKIPPED_ROW) { rows.push(row); }
  }
  return highest + 1n;
}

/** Writes Delta transaction markers per partition for replay-safe recovery. */
export class DeltaSinkAdapter<Row extends Record<string, unknown> = Record<string, unknown>> {
  readonly name: string;
  readonly revalidateOnReplay = true;

  private table: DeltaTableLike<Row>;
  private tableId: string | undefined;
  private readonly observed = new Map<string, WriterProgress>();
  private readonly conflictRetries: number;
  private readonly identityGuard = new TopicIdentityResetGuard();
  private operationQueue: Promise<void> = Promise.resolve();

  constructor(
    table: DeltaTableLike<Row>,
    private readonly source: Parameters<typeof resolveSource>[0],
    private readonly options: DeltaSinkOptions = {},
  ) {
    const settings = resolveSinkAdapterSettings(options, 'delta');
    this.name = settings.name;
    this.conflictRetries = settings.conflictRetries;
    const { expectedTableId } = options;
    if (expectedTableId !== undefined && (typeof expectedTableId !== 'string' || !expectedTableId.trim())) {
      throw new KafkaLakehouseError('INVALID_ARGUMENT', 'expectedTableId must be a non-empty string');
    }
    this.tableId = expectedTableId;
    this.table = this.checkedTable(table);
  }

  async resolvedSource(): Promise<ResolvedKafkaSource> {
    return resolveSource(this.source);
  }

  async checkpoint(source?: ResolvedKafkaSource): Promise<SinkCheckpoint> {
    const resolved = source ?? await this.resolvedSource();
    return this.withOperationLock(async () => {
      this.table = this.checkedTable(await this.table.latest());
      return this.checkpointFromCurrentTable(resolved);
    });
  }

  private checkedTable(table: DeltaTableLike<Row>): DeltaTableLike<Row> {
    // A recreated table can have the same path and schema but none of the earlier rows.
    const id = table.metadata?.id;
    this.tableId ??= id;
    if (id !== this.tableId) {
      throw new KafkaLakehouseError(
        'TABLE_REPLACED',
        `Delta sink ${this.name} expected table ID ${this.tableId}, received ${id ?? 'no ID'}. ` +
          'Verify the destination and its replay position before restarting.',
      );
    }
    return table;
  }

  private async checkpointFromCurrentTable(
    resolved: ResolvedKafkaSource,
  ): Promise<SinkCheckpoint> {
    this.assertTransactionMarkersRetained();
    const state = versionState(this.table, resolved);
    // Restoring an older copy can preserve the table ID while removing committed records.
    const stream = deltaIdentityPrefix(resolved);
    const previous = this.observed.get(stream);
    if (previous) { assertWriterProgress(this.name, previous, state); }
    assertSinkCheckpointInitialized(
      state.initialized,
      this.hasTableHistory(),
      this.options.initialization,
      'Delta table already has data',
    );
    const checkpoint = checkpointFromVersionState(this.name, state);
    const reset = await this.identityGuard.check(
      checkpoint,
      resolved.topicIdentity,
      this.options.acceptTopicReset,
    );
    if (this.tableId !== undefined && !reset) {
      this.observed.set(stream, { nextOffsets: new Map(state.nextOffsets), writerEpoch: state.writerEpoch });
    }
    return reset
      ? topicResetCheckpoint(this.name, resolved.topicIdentity, state.writerEpoch)
      : checkpoint;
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
    return this.withOperationLock(async () => {
      const candidates = deduplicateCandidates<Row>(records, inputRows);
      const byPartition = new Map<number, typeof candidates>();
      for (const candidate of candidates) {
        const bucket = byPartition.get(candidate.record.partition) ?? [];
        bucket.push(candidate);
        byPartition.set(candidate.record.partition, bucket);
      }
      const partitions = [...byPartition].sort(([left], [right]) => left - right);
      let submittedRows = 0;
      if (!partitions.length) {
        this.table = this.checkedTable(await this.table.latest());
      } else if (this.table.appendWithTransactions) {
        submittedRows = await this.writePartitions(resolved, partitions, epoch, mappedFrom);
      } else {
        // Older tables can persist only one marker per append.
        for (const partition of partitions) {
          submittedRows += await this.writePartitions(resolved, [partition], epoch, mappedFrom);
        }
      }
      const checkpoint = await this.checkpointFromCurrentTable(resolved);
      if (mappedFrom) { assertWriterProgress(this.name, mappedFrom, checkpoint); }
      return {
        checkpoint,
        insertedRows: submittedRows,
        commitId: `${resolved.sourceId}|${resolved.topicIdentity}|${partitions.map(([partition]) => partition).join(',')}`,
      };
    });
  }

  private async withOperationLock<Result>(operation: () => Promise<Result>): Promise<Result> {
    const previous = this.operationQueue;
    let release!: () => void;
    this.operationQueue = new Promise<void>((resolve) => {
      release = resolve;
    });
    await previous;
    try {
      return await operation();
    } finally {
      release();
    }
  }

  private async writePartitions(
    source: ResolvedKafkaSource,
    partitions: readonly PartitionBatch<Row>[],
    writerEpoch: bigint,
    mappedFrom: WriterProgress | undefined,
  ): Promise<number> {
    let lastConflict: unknown;
    for (let attempt = 0; attempt <= this.conflictRetries; attempt += 1) {
      this.table = this.checkedTable(await this.table.latest());
      const checkpoint = await this.checkpointFromCurrentTable(source);
      const fenceError = writerEpochError(writerEpoch, checkpoint.writerEpoch);
      if (fenceError) {
        throw fenceError;
      }
      // A cached checkpoint can cover partitions absent from this batch.
      if (mappedFrom) { assertWriterProgress(this.name, mappedFrom, checkpoint); }
      // A competing writer can advance only part of the batch. Rebuild both
      // the rows and the transaction list after every conflict refresh.
      const acceptedRows: Row[] = [];
      const transactions: DeltaAppendOptions['transaction'][] = [];
      const expected = new Map(checkpoint.nextOffsets);
      for (const [partition, candidates] of partitions) {
        const previous = checkpoint.nextOffsets.get(partition) ?? 0n;
        const next = collectPending(candidates, previous, acceptedRows);
        if (next === previous) { continue; }
        expected.set(partition, next);
        transactions.push({ appId: deltaAppId(source, writerEpoch, partition), version: next });
      }
      if (!transactions.length) { return 0; }
      try {
        let updated: DeltaTableLike<Row>;
        if (transactions.length === 1) {
          updated = await this.table.append(acceptedRows, { transaction: transactions[0]!, retries: 0 });
        } else if (this.table.appendWithTransactions) {
          updated = await this.table.appendWithTransactions(acceptedRows, transactions);
        } else {
          throw new KafkaLakehouseError(
            'INVALID_CHECKPOINT',
            'Refreshed Delta table no longer supports committing multiple transaction markers',
          );
        }
        this.table = this.checkedTable(updated);
        // Stable tables recheck every submitted marker on the next checkpoint.
        // For handles without an ID, verify the grouped result immediately.
        const progress = { nextOffsets: expected, writerEpoch };
        if (this.tableId !== undefined) {
          this.observed.set(deltaIdentityPrefix(source), progress);
        } else if (transactions.length > 1) {
          assertWriterProgress(this.name, progress, versionState(updated, source));
        }
        return acceptedRows.length;
      } catch (error) {
        if (isCommitConflict(error) && attempt < this.conflictRetries) {
          lastConflict = error;
          await waitForConflictRetry(attempt);
          continue;
        }
        throw error;
      }
    }
    throw new KafkaLakehouseError(
      'COMMIT_CONFLICT',
      `Delta batch commit did not succeed after ` +
        `${this.conflictRetries + 1} attempts`,
      { cause: lastConflict },
    );
  }

  private hasTableHistory(): boolean {
    return this.table.version > 0n || (this.table.files?.().length ?? 0) > 0;
  }

  private assertTransactionMarkersRetained(): void {
    const retention = this.table.metadata?.configuration?.[
      'delta.setTransactionRetentionDuration'
    ];
    if (retention !== undefined) {
      throw new KafkaLakehouseError(
        'DELTA_TRANSACTION_RETENTION',
        'Delta table transaction markers expire under delta.setTransactionRetentionDuration; ' +
          'remove this property to keep Kafka checkpoints available for quiet partitions',
      );
    }
  }

}

export type DeltaSink = DeltaSinkAdapter;
