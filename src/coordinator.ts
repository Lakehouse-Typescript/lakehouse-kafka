import { AtomicIcebergWriter, type AtomicIcebergCatalog, type AtomicIcebergTable } from './atomic-iceberg.js';
import { SinkFanoutError, unconfirmedProgress } from './error-definitions.js';
export { SinkFanoutError } from './error-definitions.js';
import { KafkaLakehouseError } from './errors.js';
import { createBatchMapper } from './schema-registry.js';
import { prepareBatch } from './batch.js';
import { assertBatchCoverage, awaitMapping, type BatchContext } from './batch-admission.js';
import { lowestNextOffset } from './offset-utils.js';
import { checkTopicIdentity, resolveSource } from './source-identity.js';
import { SKIPPED_ROW } from './skipped-row.js';
import { assertCheckpointProgress, isPickedOffset } from './iceberg-offset-ranges.js';
import { assertCheckpointPositions, writerEpochError } from './sink-utils.js';
import { hasWriteOutcome, mustStopDelivery } from './write-outcome.js';
import type {
  KafkaRecord,
  KafkaSource,
  ResolvedKafkaSource,
  SinkCheckpoint,
  SinkBinding,
} from './types.js';

interface SinkProgressBase {
  readonly sink: string;
  readonly lagByPartition: ReadonlyMap<number, bigint>;
  readonly insertedRows?: number;
}

export type SinkProgress = SinkProgressBase & (
  | { readonly state: 'confirmed'; readonly confirmed: true; readonly checkpoint: SinkCheckpoint; readonly error?: never }
  | { readonly state: 'pending'; readonly confirmed: false; readonly checkpoint?: SinkCheckpoint; readonly error?: never }
  | { readonly state: 'failed'; readonly confirmed: false; readonly checkpoint?: SinkCheckpoint; readonly error: unknown }
);

interface SinkProgressDetails {
  readonly error?: unknown;
  readonly insertedRows?: number;
}

interface MappingFailure {
  readonly index: number;
  readonly record: KafkaRecord;
  readonly error: unknown;
}

interface SinkMappingAttempt {
  readonly sink: string;
  readonly rows: unknown[];
  readonly failures: MappingFailure[];
}

type SinkWriteAttempt = PromiseSettledResult<
  Awaited<ReturnType<SinkBinding['adapter']['writeBatch']>>
>;

export interface FanoutResult {
  readonly source: ResolvedKafkaSource;
  readonly statuses: ReadonlyMap<string, SinkProgress>;
  readonly targetOffsets: ReadonlyMap<number, bigint>;
  readonly safeOffsets: ReadonlyMap<number, bigint>;
}

export interface KafkaLakehouseSinkOptions {
  readonly writerEpoch?: bigint;
  readonly mappingConcurrency?: number;
  readonly onPoisonBatch?: (failure: PoisonBatchFailure) => 'retry' | 'skip' | Promise<'retry' | 'skip'>;
}

export interface AtomicIcebergSinkOptions extends KafkaLakehouseSinkOptions {
  /** Shared by all table receipt and recovery reads. Defaults to 5000 ms. */
  readonly verificationTimeoutMs?: number;
  /** In atomic mode only record mapping failures are eligible for quarantine. */
  readonly onPoisonBatch?: NonNullable<KafkaLakehouseSinkOptions['onPoisonBatch']>;
  /** Retries of the entire transaction after a catalog conflict. Defaults to 4. */
  readonly conflictRetries?: number;
}

export interface PoisonBatchFailure {
  /** Records to quarantine. Mapping failures are deduplicated by topic, partition, and offset. */
  readonly records: readonly KafkaRecord[];
  /** Full pending batch for context when only some records need quarantine. */
  readonly batchRecords: readonly KafkaRecord[];
  readonly failures: readonly {
    readonly sink: string;
    /** All sinks that failed to map this record. */
    readonly sinks?: readonly string[];
    readonly record?: KafkaRecord;
    readonly error: unknown;
    /** All mapping errors reported for this record. */
    readonly errors?: readonly unknown[];
  }[];
}

function uniqueMappingFailures(
  attempts: readonly SinkMappingAttempt[],
): PoisonBatchFailure['failures'] {
  // The pending batch already has exactly one record object per Kafka position.
  const grouped = new Map<KafkaRecord, {
    record: KafkaRecord;
    sinks: string[];
    errors: unknown[];
  }>();
  for (const { sink, failures } of attempts) {
    for (const outcome of failures) {
      const failure = grouped.get(outcome.record) ?? {
        record: outcome.record,
        sinks: [],
        errors: [],
      };
      if (!failure.sinks.includes(sink)) failure.sinks.push(sink);
      failure.errors.push(outcome.error);
      grouped.set(outcome.record, failure);
    }
  }
  return [...grouped.values()].map(({ record, sinks, errors }) => ({
    sink: sinks[0]!,
    sinks,
    record,
    error: errors[0],
    errors,
  }));
}

function lag(
  target: ReadonlyMap<number, bigint>,
  checkpoint: SinkCheckpoint | undefined,
): Map<number, bigint> {
  return new Map([...target].map(([partition, next]) => {
    const committed = checkpoint?.nextOffsets.get(partition) ?? 0n;
    return [partition, next > committed ? next - committed : 0n];
  }));
}

function createSinkProgress(
  sink: string,
  target: ReadonlyMap<number, bigint>,
  checkpoint: SinkCheckpoint | undefined,
  confirmed: boolean,
  details: SinkProgressDetails = {},
): SinkProgress {
  const base = {
    sink,
    lagByPartition: lag(target, checkpoint),
    ...(details.insertedRows !== undefined && { insertedRows: details.insertedRows }),
  };
  if (confirmed && checkpoint) return { ...base, state: 'confirmed', confirmed: true, checkpoint };
  const progress = { ...base, ...(checkpoint && { checkpoint }), confirmed: false as const };
  return 'error' in details
    ? { ...progress, state: 'failed', error: details.error }
    : { ...progress, state: 'pending' };
}

function coversTarget(
  offsets: ReadonlyMap<number, bigint>,
  target: ReadonlyMap<number, bigint>,
): boolean {
  for (const [partition, next] of target) {
    if ((offsets.get(partition) ?? 0n) < next) {
      return false;
    }
  }
  return true;
}

function safeOffsetsFor(
  target: ReadonlyMap<number, bigint>,
  checkpoints: readonly SinkCheckpoint[],
): Map<number, bigint> {
  const safeOffsets = new Map<number, bigint>();
  for (const partition of target.keys()) {
    safeOffsets.set(partition, lowestNextOffset(checkpoints, partition));
  }
  return safeOffsets;
}

async function validateCheckpoint(
  checkpoint: SinkCheckpoint,
  sink: string,
  source: ResolvedKafkaSource,
): Promise<SinkCheckpoint> {
  assertCheckpointPositions(checkpoint, sink);
  if (checkpoint.sink !== sink) {
    throw new KafkaLakehouseError(
      'CHECKPOINT_SINK_MISMATCH',
      `Sink ${sink} returned a checkpoint for ${checkpoint.sink}`,
    );
  }
  // An adapter that approves a reset returns the new topic's starting position.
  await checkTopicIdentity(checkpoint, source.topicIdentity);
  return checkpoint;
}

async function readCheckpoint(
  adapter: SinkBinding['adapter'],
  source: ResolvedKafkaSource,
): Promise<SinkCheckpoint> {
  return validateCheckpoint(await adapter.checkpoint(source), adapter.name, source);
}

/** Coordinates lakehouse commits and reports the safe Kafka offset. */
export class KafkaLakehouseSink {
  private readonly activePartitions = new Set<number>();
  private readonly sinkList: readonly SinkBinding[];
  private readonly writerEpoch: bigint;
  private readonly mappingConcurrency: number;
  private readonly onPoisonBatch: KafkaLakehouseSinkOptions['onPoisonBatch'];
  private latestStatuses = new Map<string, SinkProgress>();
  private atomicWriter?: AtomicIcebergWriter;

  /** Publish rows and checkpoints for all specified Iceberg tables in one catalog commit. */
  static atomicIceberg(
    source: KafkaSource,
    catalog: AtomicIcebergCatalog,
    tables: readonly AtomicIcebergTable[],
    options: AtomicIcebergSinkOptions = {},
  ): KafkaLakehouseSink {
    const writer = new AtomicIcebergWriter(
      source, catalog, tables, options.conflictRetries ?? 4, options.verificationTimeoutMs,
    );
    const sink = new KafkaLakehouseSink(source, writer.bindings, options);
    sink.atomicWriter = writer;
    return sink;
  }

  constructor(
    private readonly source: KafkaSource,
    sinks: readonly SinkBinding[],
    writerEpochOrOptions: bigint | KafkaLakehouseSinkOptions = 0n,
  ) {
    const writerEpoch = typeof writerEpochOrOptions === 'bigint'
      ? writerEpochOrOptions
      : writerEpochOrOptions.writerEpoch ?? 0n;
    this.onPoisonBatch = typeof writerEpochOrOptions === 'bigint'
      ? undefined
      : writerEpochOrOptions.onPoisonBatch;
    this.mappingConcurrency = typeof writerEpochOrOptions === 'bigint'
      ? 64 : writerEpochOrOptions.mappingConcurrency ?? 64;
    if (sinks.length === 0) {
      throw new KafkaLakehouseError('INVALID_ARGUMENT', 'At least one lakehouse sink is required');
    }
    if (new Set(sinks.map(({ adapter }) => adapter.name)).size !== sinks.length) {
      throw new KafkaLakehouseError('INVALID_ARGUMENT', 'Sink names must be unique');
    }
    if (writerEpoch < 0n) {
      throw new KafkaLakehouseError('INVALID_ARGUMENT', 'writerEpoch must be non-negative');
    }
    if (!Number.isSafeInteger(this.mappingConcurrency) || this.mappingConcurrency < 1) {
      throw new KafkaLakehouseError('INVALID_ARGUMENT', 'mappingConcurrency must be a positive safe integer');
    }
    this.writerEpoch = writerEpoch;
    this.sinkList = [...sinks];
  }

  get statuses(): ReadonlyMap<string, SinkProgress> {
    return this.latestStatuses;
  }

  async resolveSource(): Promise<ResolvedKafkaSource> {
    return resolveSource(this.source);
  }

  async checkpoints(
    resolvedSource?: ResolvedKafkaSource,
  ): Promise<ReadonlyMap<string, SinkCheckpoint>> {
    const source = resolvedSource ?? await this.resolveSource();
    const pairs = await Promise.all(this.sinkList.map(async ({ adapter }) => [
      adapter.name,
      await readCheckpoint(adapter, source),
    ] as const));
    return new Map(pairs);
  }

  private async decidePoisonBatch(
    records: readonly KafkaRecord[],
    batchRecords: readonly KafkaRecord[],
    failures: PoisonBatchFailure['failures'],
    statuses: Map<string, SinkProgress>,
  ): Promise<'retry' | 'skip'> {
    try {
      return await this.onPoisonBatch?.({ records, batchRecords, failures }) ?? 'retry';
    } catch (cause) {
      this.failBatch(statuses, { cause });
    }
  }

  private failBatch(
    statuses: Map<string, SinkProgress>,
    options?: ErrorOptions,
  ): never {
    this.latestStatuses = statuses;
    throw new SinkFanoutError(statuses, options);
  }

  private skippedRowsFor(
    records: readonly KafkaRecord[],
  ): ReadonlyMap<string, readonly unknown[]> {
    return new Map<string, readonly unknown[]>(this.sinkList.map(({ adapter }) => [
      adapter.name,
      records.map(() => SKIPPED_ROW),
    ] as const));
  }

  private failureStatusesFor(
    target: ReadonlyMap<number, bigint>,
    checkpoints: ReadonlyMap<string, SinkCheckpoint>,
    detailsForSink: (sink: string) => SinkProgressDetails,
  ): Map<string, SinkProgress> {
    const statuses = new Map<string, SinkProgress>();
    for (const { adapter } of this.sinkList) {
      statuses.set(adapter.name, createSinkProgress(
        adapter.name,
        target,
        checkpoints.get(adapter.name),
        false,
        detailsForSink(adapter.name),
      ));
    }
    return statuses;
  }

  private async mapRecordsForSinks(
    records: readonly KafkaRecord[],
    offsets: readonly bigint[],
    source: ResolvedKafkaSource,
    checkpoints: ReadonlyMap<string, SinkCheckpoint>,
    signal?: AbortSignal,
  ): Promise<SinkMappingAttempt[]> {
    const attempts = this.sinkList.map(({ adapter }) => ({
      sink: adapter.name,
      rows: new Array<unknown>(records.length),
      failures: [] as MappingFailure[],
      checkpoint: checkpoints.get(adapter.name),
    }));
    const map = createBatchMapper();
    const total = records.length * this.sinkList.length;
    let next = 0;
    const mapNext = async (): Promise<void> => {
      while (next < total) {
        signal?.throwIfAborted();
        const position = next++;
        const sinkIndex = position % this.sinkList.length;
        const recordIndex = Math.floor(position / this.sinkList.length);
        const { mapRecord } = this.sinkList[sinkIndex]!;
        const record = records[recordIndex]!;
        const { rows, failures, checkpoint } = attempts[sinkIndex]!;
        const offset = offsets[recordIndex]!;
        if (checkpoint && (
          (checkpoint.nextOffsets.get(record.partition) ?? 0n) > offset ||
          isPickedOffset(checkpoint, record.partition, offset)
        )) {
          rows[recordIndex] = SKIPPED_ROW;
          continue;
        }
        try {
          const mapped = map(mapRecord, record, source);
          // Keep synchronous projections off the promise queue. Await thenables
          // as well as native promises, including those from other realms.
          const row = mapped && typeof mapped === 'object' && 'then' in mapped ? await mapped : mapped;
          rows[recordIndex] = row === undefined ? SKIPPED_ROW : row;
        } catch (error) {
          failures.push({ index: recordIndex, record, error });
        }
      }
    };
    const workers: Promise<void>[] = [];
    while (next < total && workers.length < this.mappingConcurrency) {
      workers.push(mapNext());
    }
    await Promise.all(workers);
    // Async projections can finish in any order. Report failures in delivery order.
    for (const { failures } of attempts) {
      failures.sort((left, right) => left.index - right.index);
    }
    return attempts;
  }

  private async writeBatchToSinks(
    records: readonly KafkaRecord[],
    rowsBySink: ReadonlyMap<string, readonly unknown[]>,
    source: ResolvedKafkaSource,
    before: ReadonlyMap<string, SinkCheckpoint>,
  ): Promise<SinkWriteAttempt[]> {
    if (this.atomicWriter) {
      try {
        const results = await this.atomicWriter.writeBatch(records, rowsBySink, this.writerEpoch, source, before);
        return results.map((value) => ({ status: 'fulfilled', value }));
      } catch (reason) {
        return this.sinkList.map(() => ({ status: 'rejected', reason }));
      }
    }
    return Promise.allSettled(this.sinkList.map(async ({ adapter }) => {
      const result = await adapter.writeBatch(
        records, rowsBySink.get(adapter.name)!, this.writerEpoch, source, before.get(adapter.name),
      );
      await validateCheckpoint(result?.checkpoint, adapter.name, source);
      return result;
    }));
  }

  private async statusesFromWrites(
    attempts: readonly SinkWriteAttempt[],
    target: ReadonlyMap<number, bigint>,
    before: ReadonlyMap<string, SinkCheckpoint>,
    source: ResolvedKafkaSource,
  ): Promise<Map<string, SinkProgress>> {
    const statuses = new Map<string, SinkProgress>();
    for (let index = 0; index < this.sinkList.length; index += 1) {
      const { adapter } = this.sinkList[index]!;
      const attempt = attempts[index]!;
      if (attempt.status === 'fulfilled') {
        const checkpoint = attempt.value.checkpoint;
        const complete = coversTarget(checkpoint.nextOffsets, target);
        const details: SinkProgressDetails = {
          insertedRows: attempt.value.insertedRows,
          ...(!complete && {
            error: new KafkaLakehouseError(
              'INVALID_CHECKPOINT',
              `Sink ${adapter.name} returned before the batch offsets were durable`,
            ),
          }),
        };
        statuses.set(adapter.name, createSinkProgress(
          adapter.name,
          target,
          checkpoint,
          complete,
          details,
        ));
      } else {
        let checkpoint = before.get(adapter.name);
        let error = attempt.reason;
        try {
          // An uncertain commit has already spent its verification budget in the writer.
          if (!hasWriteOutcome(error, 'COMMIT_STATE_UNKNOWN')) {
            checkpoint = await readCheckpoint(adapter, source);
          }
        } catch (cause) {
          // Keep the last known durable checkpoint when this refresh is unavailable.
          if (mustStopDelivery(cause) && !mustStopDelivery(attempt.reason)) {
            error = new AggregateError([attempt.reason, cause], 'Checkpoint verification failed after a write error');
          }
        }
        statuses.set(adapter.name, createSinkProgress(
          adapter.name,
          target,
          checkpoint,
          false,
          { error },
        ));
      }
    }
    return statuses;
  }

  async processBatch(records: readonly KafkaRecord[], context: BatchContext = {}): Promise<FanoutResult> {
    context.signal?.throwIfAborted();
    const batch = prepareBatch(records, context.source?.topic ?? this.source.topic);
    for (const partition of batch.target.keys()) {
      if (this.activePartitions.has(partition)) {
        throw new KafkaLakehouseError('PARTITION_BUSY', `Partition ${partition} already has a batch in progress`);
      }
    }
    for (const partition of batch.target.keys()) { this.activePartitions.add(partition); }
    try {
      const readFrom = context.readFrom && new Map(context.readFrom);
      const source = context.source ?? await this.resolveSource();
      return await this.processReserved(batch, source, context, readFrom);
    } finally {
      for (const partition of batch.target.keys()) { this.activePartitions.delete(partition); }
    }
  }

  private async processReserved(
    { unique, offsets, target }: ReturnType<typeof prepareBatch>, source: ResolvedKafkaSource,
    context: BatchContext, readFrom: BatchContext['readFrom'],
  ): Promise<FanoutResult> {
    context.signal?.throwIfAborted();
    if (unique.length === 0) {
      const checkpoints = await this.checkpoints(source);
      const emptyTarget = new Map<number, bigint>();
      const statuses = new Map([...checkpoints].map(([sink, checkpoint]) => [
        sink,
        createSinkProgress(sink, emptyTarget, checkpoint, true, { insertedRows: 0 }),
      ]));
      this.latestStatuses = statuses;
      return {
        source,
        statuses,
        targetOffsets: new Map(),
        safeOffsets: new Map(),
      };
    }

    const before = new Map<string, SinkCheckpoint>();
    const refresh: SinkBinding[] = [];
    const beforeFailures = new Map<string, unknown>();
    for (const binding of this.sinkList) {
      const name = binding.adapter.name;
      const cached = context?.checkpoints?.get(name);
      // New tables can have an empty checkpoint before the first topic identity is stored.
      // Only offsets for this incarnation can suppress mapping or confirm a replay.
      if (cached?.sink === name && (cached.topicIdentity === source.topicIdentity ||
        (cached.topicIdentity === undefined && !cached.nextOffsets?.size && !cached.pickedOffsets?.size))) {
        try {
          assertCheckpointPositions(cached, name);
        } catch (error) {
          beforeFailures.set(name, error);
          continue;
        }
        before.set(name, cached);
        // A restore can lower the stored epoch. Keep an existing fence on this writer.
        if (cached.writerEpoch > this.writerEpoch) continue;
        // Partitions covered entirely by the cache can bypass writeBatch and its table checks.
        if (!binding.adapter.revalidateOnReplay ||
          ![...target].some(([partition, next]) => (cached.nextOffsets.get(partition) ?? 0n) >= next)) {
          continue;
        }
      }
      refresh.push(binding);
    }
    if (refresh.length) {
      await Promise.all(refresh.map(async ({ adapter }) => {
        try {
          const cached = before.get(adapter.name);
          const current = await readCheckpoint(adapter, source);
          if (cached) assertCheckpointProgress(cached, current);
          before.set(adapter.name, current);
        } catch (error) {
          beforeFailures.set(adapter.name, error);
        }
      }));
    }
    if (beforeFailures.size > 0) {
      const statuses = this.failureStatusesFor(target, before, (sink) =>
        beforeFailures.has(sink) ? { error: beforeFailures.get(sink) } : {});
      this.failBatch(statuses);
    }

    const higherEpoch = [...before.values()].reduce(
      (maximum, checkpoint) => checkpoint.writerEpoch > maximum
        ? checkpoint.writerEpoch
        : maximum,
      this.writerEpoch,
    );
    const fenceError = writerEpochError(this.writerEpoch, higherEpoch);
    if (fenceError) {
      const statuses = this.failureStatusesFor(target, before, () => ({ error: fenceError }));
      this.failBatch(statuses);
    }

    // A replay is complete only if every sink covers the largest offset on
    // every partition. Keep checkpoint refresh and writer fencing above this check.
    const durable = safeOffsetsFor(target, [...before.values()]);
    context.signal?.throwIfAborted();
    assertBatchCoverage(unique, offsets, target, durable, before, readFrom);
    if (coversTarget(durable, target)) {
      const statuses = new Map<string, SinkProgress>();
      for (const { adapter } of this.sinkList) {
        const checkpoint = before.get(adapter.name)!;
        statuses.set(adapter.name, createSinkProgress(
          adapter.name,
          target,
          checkpoint,
          true,
          { insertedRows: 0 },
        ));
      }
      this.latestStatuses = statuses;
      return { source, statuses, targetOffsets: target, safeOffsets: durable };
    }

    // Compact only mixed batches. Leave the leading pending records in place.
    let count = 0;
    for (let i = 0; i < unique.length; i++) {
      const record = unique[i]!;
      const offset = offsets[i]!;
      if (offset >= durable.get(record.partition)!) {
        if (count !== i) {
          unique[count] = record;
          offsets[count] = offset;
        }
        count++;
      }
    }
    const pending = unique;
    pending.length = count;
    offsets.length = count;

    const mappingAttempts = await awaitMapping(
      this.mapRecordsForSinks(pending, offsets, source, before, context.signal), context.signal,
    );
    context.signal?.throwIfAborted();
    const mappingFailures = uniqueMappingFailures(mappingAttempts);
    let skipped = false;

    if (mappingFailures.length > 0) {
      // Grouping by record can hide a later checkpoint failure behind a bad row.
      const errorsBySink = new Map<string, unknown>();
      for (const { sink, failures } of mappingAttempts) {
        for (const outcome of failures) {
          if (!errorsBySink.has(sink) || mustStopDelivery(outcome.error)) {
            errorsBySink.set(sink, outcome.error);
          }
        }
      }
      const fallbackError = mappingFailures[0]!.error;
      const statuses = this.failureStatusesFor(target, before, (sink) => ({
        error: errorsBySink.get(sink) ?? fallbackError,
      }));
      if ([...errorsBySink.values()].some(mustStopDelivery)) this.failBatch(statuses);
      this.latestStatuses = statuses;
      const poisonRecords = mappingFailures.map(({ record }) => record!);
      const decision = await this.decidePoisonBatch(
        poisonRecords,
        pending,
        mappingFailures,
        statuses,
      );
      if (decision !== 'skip') {
        this.failBatch(statuses);
      }
      skipped = true;
      // A failure in any projection skips this position in every destination.
      const skippedIndices = new Set<number>();
      for (const { failures } of mappingAttempts) {
        for (const { index } of failures) {
          skippedIndices.add(index);
        }
      }
      for (const { rows } of mappingAttempts) {
        for (const index of skippedIndices) {
          rows[index] = SKIPPED_ROW;
        }
      }
    }

    context.signal?.throwIfAborted();
    const rowsBySink = new Map(mappingAttempts.map(({ sink, rows }) => [sink, rows]));
    let attempts = await this.writeBatchToSinks(pending, rowsBySink, source, before);
    let statuses = await this.statusesFromWrites(attempts, target, before, source);
    let unconfirmed = unconfirmedProgress(statuses);
    // An adapter may return a valid but incomplete acknowledgement. Preserve
    // its configured batch policy while stopping on rejected checkpoint reads.
    if (attempts.some((attempt, index) => attempt.status === 'rejected' &&
      mustStopDelivery(statuses.get(this.sinkList[index]!.adapter.name)!.error))) {
      this.failBatch(statuses);
    }
    // A transaction failure does not identify a bad record. Never turn a
    // failed atomic commit into a checkpoint-only commit via onPoisonBatch.
    if (unconfirmed.length > 0 && !skipped && !this.atomicWriter) {
      this.latestStatuses = statuses;
      const failures = unconfirmed.map(({ sink, error }) => ({
        sink,
        error: error ?? new Error(`Sink ${sink} did not confirm the batch`),
      }));
      const decision = await this.decidePoisonBatch(pending, pending, failures, statuses);
      if (decision === 'skip') {
        attempts = await this.writeBatchToSinks(
          pending,
          this.skippedRowsFor(pending),
          source,
          before,
        );
        statuses = await this.statusesFromWrites(attempts, target, before, source);
        unconfirmed = unconfirmedProgress(statuses);
      }
    }
    if (unconfirmed.length > 0) {
      this.failBatch(statuses);
    }
    this.latestStatuses = statuses;

    const checkpoints = [...statuses.values()].map(({ checkpoint }) => checkpoint!);
    const safeOffsets = safeOffsetsFor(target, checkpoints);
    return { source, statuses, targetOffsets: target, safeOffsets };
  }
}
