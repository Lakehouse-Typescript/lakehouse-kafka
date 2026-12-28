import { KafkaLakehouseError } from './errors.js';
import { assertRecordsMatchTopic, candidatesAfterCheckpoint, deduplicateCandidates } from './batch.js';
import type { DeduplicatedCandidate } from './batch.js';
import {
  deltaAppId,
  deltaIdentityPrefix,
  deltaSourcePrefix,
  legacyDeltaSourcePrefix,
  parseDeltaAppId,
  resolveSource,
} from './source-identity.js';
import { assertOffsetProgress, mergeNextOffsets, offsetPartition } from './offset-utils.js';
import type {
  CommitResult,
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

/** Writes Delta transaction markers per partition for replay-safe recovery. */
export class DeltaSinkAdapter<Row extends Record<string, unknown> = Record<string, unknown>> {
  readonly name: string;
  readonly revalidateOnReplay = true;

  private table: DeltaTableLike<Row>;
  private tableId: string | undefined;
  private readonly observedOffsets = new Map<string, ReadonlyMap<number, bigint>>();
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
    const { state, checkpoint, reset } = await this.currentCheckpointState(resolved);
    return reset
      ? topicResetCheckpoint(this.name, resolved.topicIdentity, state.writerEpoch)
      : checkpoint;
  }

  private async currentCheckpointState(
    resolved: ResolvedKafkaSource,
  ): Promise<{ readonly state: VersionState; readonly checkpoint: SinkCheckpoint; readonly reset: boolean }> {
    this.assertTransactionMarkersRetained();
    const state = versionState(this.table, resolved);
    // Restoring an older copy can preserve the table ID while removing committed records.
    const stream = deltaIdentityPrefix(resolved);
    const previous = this.observedOffsets.get(stream);
    if (previous) assertOffsetProgress(this.name, previous, state.nextOffsets);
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
      this.observedOffsets.set(stream, new Map(state.nextOffsets));
    }
    return { state, checkpoint, reset };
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
        offsetPartition(candidate.record.partition);
        const bucket = byPartition.get(candidate.record.partition) ?? [];
        bucket.push(candidate);
        byPartition.set(candidate.record.partition, bucket);
      }
      let submittedRows = 0;
      for (const [partition, partitionBatch] of [...byPartition].sort(([left], [right]) => left - right)) {
        submittedRows += await this.writePartition(
          resolved, partition, partitionBatch, epoch, mappedFrom?.nextOffsets,
        );
      }
      if (byPartition.size === 0) {
        this.table = this.checkedTable(await this.table.latest());
      }
      const checkpoint = await this.checkpointFromCurrentTable(resolved);
      if (mappedFrom) assertOffsetProgress(this.name, mappedFrom.nextOffsets, checkpoint.nextOffsets);
      return {
        checkpoint,
        insertedRows: submittedRows,
        commitId: `${resolved.sourceId}|${resolved.topicIdentity}|${[...byPartition.keys()].sort((a, b) => a - b).join(',')}`,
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

  private async writePartition(
    source: ResolvedKafkaSource,
    partition: number,
    candidates: readonly DeduplicatedCandidate<Row>[],
    writerEpoch: bigint,
    mappedFrom: ReadonlyMap<number, bigint> | undefined,
  ): Promise<number> {
    let lastConflict: unknown;
    for (let attempt = 0; attempt <= this.conflictRetries; attempt += 1) {
      this.table = this.checkedTable(await this.table.latest());
      const { state, reset } = await this.currentCheckpointState(source);
      const fenceError = writerEpochError(writerEpoch, state.writerEpoch);
      if (fenceError) {
        throw fenceError;
      }
      const offsets = reset ? new Map<number, bigint>() : state.nextOffsets;
      // A cached checkpoint can cover partitions absent from this batch.
      if (mappedFrom) assertOffsetProgress(this.name, mappedFrom, offsets);
      const previousOffset = offsets.get(partition) ?? 0n;
      const acceptedCandidates = candidatesAfterCheckpoint(
        candidates,
        new Map([[partition, previousOffset]]),
      );
      if (acceptedCandidates.length === 0) {
        return 0;
      }
      const acceptedRows = acceptedCandidates
        .filter(({ row }) => row !== SKIPPED_ROW)
        .map(({ row }) => row as Row);
      const nextOffset = mergeNextOffsets(
        new Map([[partition, previousOffset]]),
        acceptedCandidates.map(({ record }) => record),
      ).get(partition) ?? previousOffset;
      const appId = deltaAppId(source, writerEpoch, partition);
      try {
        const updated = await this.table.append(acceptedRows, {
          transaction: { appId, version: nextOffset },
          retries: 0,
        });
        this.table = this.checkedTable(updated);
        // The next partition refresh or final checkpoint must include this append.
        if (this.tableId !== undefined) {
          const expected = new Map(state.nextOffsets).set(partition, nextOffset);
          this.observedOffsets.set(deltaIdentityPrefix(source), expected);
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
      `Delta commit for partition ${partition} did not succeed after ` +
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
