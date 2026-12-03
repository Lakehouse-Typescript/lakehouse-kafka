import { KafkaLakehouseError, errorCode } from './errors.js';
import { deduplicateRecordsWithRows } from './batch.js';
import {
  checkTopicIdentity,
  deltaAppId,
  deltaSourcePrefix,
  legacyDeltaSourcePrefix,
  offsetBigInt,
  offsetPartition,
  parseDeltaAppId,
  recordsAfterCheckpoint,
  resolveSource,
} from './checkpoint.js';
import type {
  CommitResult,
  DeltaTableLike,
  KafkaRecord,
  ResolvedKafkaSource,
  SinkCheckpoint,
  SourceCheckpointOptions,
} from './types.js';

export interface DeltaSinkOptions extends SourceCheckpointOptions {
  readonly conflictRetries?: number;
  readonly initialization?: 'empty-table' | 'allow-existing';
  readonly name?: string;
}

interface Candidate<Row extends Record<string, unknown>> {
  readonly record: KafkaRecord;
  readonly row: Row;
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
      if (!value) {
        continue;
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

function normalizedEpoch(value: number | bigint): bigint {
  if (typeof value === 'number' && !Number.isSafeInteger(value)) {
    throw new KafkaLakehouseError('INVALID_ARGUMENT', 'writerEpoch must be a safe integer or bigint');
  }
  const epoch = BigInt(value);
  if (epoch < 0n) {
    throw new KafkaLakehouseError('INVALID_ARGUMENT', 'writerEpoch must be non-negative');
  }
  return epoch;
}

function isConflict(error: unknown): boolean {
  return errorCode(error) === 'COMMIT_CONFLICT' ||
    (typeof error === 'object' && error !== null &&
      'code' in error && error.code === 'DELTA_COMMIT_CONFLICT');
}

/** Writes Delta transaction markers per partition for replay-safe recovery. */
export class DeltaSinkAdapter<Row extends Record<string, unknown> = Record<string, unknown>> {
  readonly name: string;

  private table: DeltaTableLike<Row>;
  private readonly conflictRetries: number;
  private readonly approvedResets = new Set<string>();
  private operationQueue: Promise<void> = Promise.resolve();

  constructor(
    table: DeltaTableLike<Row>,
    private readonly source: Parameters<typeof resolveSource>[0],
    private readonly options: DeltaSinkOptions = {},
  ) {
    this.table = table;
    this.name = options.name ?? 'delta';
    if (this.name.trim().length === 0) {
      throw new KafkaLakehouseError('INVALID_ARGUMENT', 'Sink name must not be empty');
    }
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
    return this.withOperationLock(async () => {
      this.table = await this.table.latest();
      return this.checkpointFromCurrentTable(resolved);
    });
  }

  private async checkpointFromCurrentTable(
    resolved: ResolvedKafkaSource,
  ): Promise<SinkCheckpoint> {
    this.assertTransactionMarkersRetained();
    const state = versionState(this.table, resolved);
    if (!state.initialized && this.hasTableHistory() &&
      this.options.initialization !== 'allow-existing') {
      throw new KafkaLakehouseError(
        'UNINITIALIZED_TABLE',
        'The Delta table already has data but no Kafka checkpoint; ' +
          'set initialization to allow-existing to start a new source at the configured initial Kafka position',
      );
    }
    const checkpoint: SinkCheckpoint = {
      sink: this.name,
      ...(state.topicIdentity && { topicIdentity: state.topicIdentity }),
      nextOffsets: state.nextOffsets,
      writerEpoch: state.writerEpoch,
      initialized: state.initialized,
    };
    const reset = await this.checkIdentity(checkpoint, resolved.topicIdentity);
    if (!reset) {
      return checkpoint;
    }
    return {
      sink: this.name,
      topicIdentity: resolved.topicIdentity,
      nextOffsets: new Map(),
      writerEpoch: state.writerEpoch,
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
    return this.withOperationLock(async () => {
      const batch = deduplicateRecordsWithRows<Row>(records, inputRows);
      const candidates: Candidate<Row>[] = batch.records.map((record, index) => ({
        record,
        row: batch.rows[index]!,
      }));
      const byPartition = new Map<number, Candidate<Row>[]>();
      for (const candidate of candidates) {
        offsetPartition(candidate.record.partition);
        const bucket = byPartition.get(candidate.record.partition) ?? [];
        bucket.push(candidate);
        byPartition.set(candidate.record.partition, bucket);
      }
      let submittedRows = 0;
      for (const [partition, partitionBatch] of [...byPartition].sort(([left], [right]) => left - right)) {
        submittedRows += await this.writePartition(resolved, partition, partitionBatch, epoch);
      }
      if (byPartition.size === 0) {
        this.table = await this.table.latest();
      }
      const checkpoint = await this.checkpointFromCurrentTable(resolved);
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
    candidates: readonly Candidate<Row>[],
    writerEpoch: bigint,
  ): Promise<number> {
    let lastConflict: unknown;
    for (let attempt = 0; attempt <= this.conflictRetries; attempt += 1) {
      this.table = await this.table.latest();
      this.assertTransactionMarkersRetained();
      const state = versionState(this.table, source);
      if (!state.initialized && this.hasTableHistory() &&
        this.options.initialization !== 'allow-existing') {
        throw new KafkaLakehouseError(
          'UNINITIALIZED_TABLE',
          'The Delta table already has data but no Kafka checkpoint; ' +
            'set initialization to allow-existing to start a new source at the configured initial Kafka position',
        );
      }
      const checkpoint: SinkCheckpoint = {
        sink: this.name,
        ...(state.topicIdentity && { topicIdentity: state.topicIdentity }),
        nextOffsets: state.nextOffsets,
        writerEpoch: state.writerEpoch,
        initialized: state.initialized,
      };
      const reset = await this.checkIdentity(checkpoint, source.topicIdentity);
      if (state.writerEpoch > writerEpoch) {
        throw new KafkaLakehouseError(
          'WRITER_FENCED',
          `Writer epoch ${writerEpoch} is fenced by epoch ${state.writerEpoch}`,
        );
      }
      const previousOffset = reset ? 0n : state.nextOffsets.get(partition) ?? 0n;
      const accepted = recordsAfterCheckpoint(
        candidates.map(({ record }) => record),
        new Map([[partition, previousOffset]]),
      );
      if (accepted.length === 0) {
        return 0;
      }
      const acceptedOffsets = new Set(accepted.map((record) => `${record.partition}/${offsetBigInt(record.offset)}`));
      const acceptedRows = candidates
        .filter(({ record }) => acceptedOffsets.has(`${record.partition}/${offsetBigInt(record.offset)}`))
        .map(({ row }) => row);
      const nextOffset = accepted.reduce((maximum, record) => {
        const next = offsetBigInt(record.offset) + 1n;
        return next > maximum ? next : maximum;
      }, previousOffset);
      const appId = deltaAppId(source, writerEpoch, partition);
      try {
        const updated = await this.table.append(acceptedRows, {
          transaction: { appId, version: nextOffset },
          retries: 0,
        });
        this.table = updated;
        return acceptedRows.length;
      } catch (error) {
        if (isConflict(error) && attempt < this.conflictRetries) {
          lastConflict = error;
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

export type DeltaSink = DeltaSinkAdapter;
