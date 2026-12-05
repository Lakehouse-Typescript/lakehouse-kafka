import { KafkaLakehouseError } from './errors.js';
import { deduplicateBatch } from './batch.js';
import { lowestNextOffset, offsetBigInt } from './offset-utils.js';
import { resolveSource } from './source-identity.js';
import { SKIPPED_ROW } from './skipped-row.js';
import { isPickedOffset } from './iceberg-offset-ranges.js';
import type {
  KafkaRecord,
  KafkaSource,
  ResolvedKafkaSource,
  SinkCheckpoint,
  SinkBinding,
} from './types.js';

export interface SinkProgress {
  readonly sink: string;
  readonly confirmed: boolean;
  readonly checkpoint?: SinkCheckpoint;
  readonly lagByPartition: ReadonlyMap<number, bigint>;
  readonly error?: unknown;
  readonly insertedRows?: number;
}

export interface FanoutResult {
  readonly source: ResolvedKafkaSource;
  readonly statuses: ReadonlyMap<string, SinkProgress>;
  readonly targetOffsets: ReadonlyMap<number, bigint>;
  readonly safeOffsets: ReadonlyMap<number, bigint>;
}

export interface KafkaLakehouseSinkOptions {
  readonly writerEpoch?: bigint;
  readonly onPoisonBatch?: (failure: PoisonBatchFailure) => 'retry' | 'skip' | Promise<'retry' | 'skip'>;
}

export interface PoisonBatchFailure {
  readonly records: readonly KafkaRecord[];
  readonly failures: readonly {
    readonly sink: string;
    readonly record?: KafkaRecord;
    readonly error: unknown;
  }[];
}

export class SinkFanoutError extends KafkaLakehouseError {
  readonly statuses: ReadonlyMap<string, SinkProgress>;

  constructor(statuses: ReadonlyMap<string, SinkProgress>, options?: ErrorOptions) {
    const failed = [...statuses.values()].filter(({ confirmed }) => !confirmed)
      .map(({ sink }) => sink);
    super(
      'SINK_COMMIT_FAILED',
      `Kafka batch was not confirmed by every sink: ${failed.join(', ')}`,
      options,
    );
    this.name = 'SinkFanoutError';
    this.statuses = statuses;
  }
}

function targetOffsets(records: readonly KafkaRecord[]): Map<number, bigint> {
  const offsets = new Map<number, bigint>();
  for (const record of records) {
    const next = offsetBigInt(record.offset) + 1n;
    if (next > (offsets.get(record.partition) ?? 0n)) {
      offsets.set(record.partition, next);
    }
  }
  return offsets;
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

/** Coordinates independent sink commits and reports the safe Kafka offset. */
export class KafkaLakehouseSink {
  private readonly sinkList: readonly SinkBinding[];
  private readonly writerEpoch: bigint;
  private readonly onPoisonBatch: KafkaLakehouseSinkOptions['onPoisonBatch'];
  private latestStatuses = new Map<string, SinkProgress>();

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
    if (sinks.length === 0) {
      throw new KafkaLakehouseError('INVALID_ARGUMENT', 'At least one lakehouse sink is required');
    }
    if (new Set(sinks.map(({ adapter }) => adapter.name)).size !== sinks.length) {
      throw new KafkaLakehouseError('INVALID_ARGUMENT', 'Sink names must be unique');
    }
    if (writerEpoch < 0n) {
      throw new KafkaLakehouseError('INVALID_ARGUMENT', 'writerEpoch must be non-negative');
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
      await adapter.checkpoint(source),
    ] as const));
    return new Map(pairs);
  }

  async processBatch(
    records: readonly KafkaRecord[],
    context?: {
      readonly source?: ResolvedKafkaSource;
      readonly checkpoints?: ReadonlyMap<string, SinkCheckpoint>;
    },
  ): Promise<FanoutResult> {
    const source = context?.source ?? await this.resolveSource();
    const unique = deduplicateBatch(records);
    if (unique.some((record) => record.topic !== source.topic)) {
      throw new KafkaLakehouseError(
        'INVALID_ARGUMENT',
        `A batch for ${source.topic} contains a record from another topic`,
      );
    }
    if (unique.length === 0) {
      const checkpoints = await this.checkpoints();
      const statuses = new Map([...checkpoints].map(([sink, checkpoint]) => [sink, {
        sink,
        confirmed: true,
        checkpoint,
        lagByPartition: new Map<number, bigint>(),
      }]));
      this.latestStatuses = statuses;
      return {
        source,
        statuses,
        targetOffsets: new Map(),
        safeOffsets: new Map(),
      };
    }

    const target = targetOffsets(unique);
    const before = new Map(context?.checkpoints ?? []);
    const beforeFailures = new Map<string, unknown>();
    if (context?.checkpoints === undefined) {
      await Promise.all(this.sinkList.map(async ({ adapter }) => {
        try {
          before.set(adapter.name, await adapter.checkpoint(source));
        } catch (error) {
          beforeFailures.set(adapter.name, error);
        }
      }));
    }
    if (beforeFailures.size > 0) {
      const statuses = new Map<string, SinkProgress>();
      for (const { adapter } of this.sinkList) {
        const error = beforeFailures.get(adapter.name);
        statuses.set(adapter.name, {
          sink: adapter.name,
          confirmed: false,
          ...(before.get(adapter.name) && { checkpoint: before.get(adapter.name)! }),
          lagByPartition: lag(target, before.get(adapter.name)),
          ...(error !== undefined && { error }),
        });
      }
      this.latestStatuses = statuses;
      throw new SinkFanoutError(statuses);
    }

    const higherEpoch = [...before.values()].reduce(
      (maximum, checkpoint) => checkpoint.writerEpoch > maximum
        ? checkpoint.writerEpoch
        : maximum,
      this.writerEpoch,
    );
    if (higherEpoch > this.writerEpoch) {
      const error = new KafkaLakehouseError(
        'WRITER_FENCED',
        `Writer epoch ${this.writerEpoch} is fenced by epoch ${higherEpoch}`,
      );
      const statuses = new Map<string, SinkProgress>();
      for (const { adapter } of this.sinkList) {
        const checkpoint = before.get(adapter.name)!;
        statuses.set(adapter.name, {
          sink: adapter.name,
          confirmed: false,
          checkpoint,
          lagByPartition: lag(target, checkpoint),
          error,
        });
      }
      this.latestStatuses = statuses;
      throw new SinkFanoutError(statuses);
    }

    const pending = unique.filter((record) =>
      this.sinkList.some(({ adapter }) => {
        const checkpoint = before.get(adapter.name);
        return !checkpoint ||
          (checkpoint.nextOffsets.get(record.partition) ?? 0n) <=
            offsetBigInt(record.offset);
      }),
    );
    if (pending.length === 0) {
      const statuses = new Map<string, SinkProgress>();
      for (const { adapter } of this.sinkList) {
        const checkpoint = before.get(adapter.name)!;
        statuses.set(adapter.name, {
          sink: adapter.name,
          confirmed: true,
          checkpoint,
          lagByPartition: lag(target, checkpoint),
        });
      }
      this.latestStatuses = statuses;
      const checkpoints = [...statuses.values()].map(({ checkpoint }) =>
        checkpoint!,
      );
      const safeOffsets = new Map([...target.keys()].map((partition) => [
        partition,
        lowestNextOffset(checkpoints, partition),
      ]));
      return { source, statuses, targetOffsets: target, safeOffsets };
    }

    type MappingOutcome =
      | { readonly ok: true; readonly row: unknown }
      | { readonly ok: false; readonly record: KafkaRecord; readonly error: unknown };
    const mappingAttempts = await Promise.all(this.sinkList.map(async ({ adapter, mapRecord }) => ({
      sink: adapter.name,
      outcomes: await Promise.all(pending.map(async (record): Promise<MappingOutcome> => {
        const checkpoint = before.get(adapter.name);
        if (
          checkpoint &&
          ((checkpoint.nextOffsets.get(record.partition) ?? 0n) >
            offsetBigInt(record.offset) ||
            isPickedOffset(checkpoint, record.partition, offsetBigInt(record.offset)))
        ) {
          return { ok: true, row: SKIPPED_ROW };
        }
        try {
          const row = await mapRecord(record, source);
          return { ok: true, row: row === undefined ? SKIPPED_ROW : row };
        } catch (error) {
          return { ok: false, record, error };
        }
      })),
    })));
    const mappingFailures = mappingAttempts.flatMap(({ sink, outcomes }) => outcomes.flatMap((outcome) =>
      outcome.ok ? [] : [{ sink, record: outcome.record, error: outcome.error }]));
    const skipped = mappingFailures.length > 0;
    const rowsBySink = new Map<string, readonly unknown[]>();

    if (mappingFailures.length > 0) {
      const statuses = new Map<string, SinkProgress>();
      for (const { adapter } of this.sinkList) {
        const error = mappingFailures.find(({ sink }) => sink === adapter.name)?.error ??
          mappingFailures[0]!.error;
        const checkpoint = before.get(adapter.name);
        statuses.set(adapter.name, {
          sink: adapter.name,
          confirmed: false,
          ...(checkpoint && { checkpoint }),
          lagByPartition: lag(target, checkpoint),
          error,
        });
      }
      this.latestStatuses = statuses;
      let decision: 'retry' | 'skip';
      try {
        decision = await this.onPoisonBatch?.({ records: pending, failures: mappingFailures }) ?? 'retry';
      } catch (cause) {
        throw new SinkFanoutError(statuses, { cause });
      }
      if (decision !== 'skip') {
        throw new SinkFanoutError(statuses);
      }
      for (const { adapter } of this.sinkList) {
        rowsBySink.set(adapter.name, pending.map(() => SKIPPED_ROW));
      }
    } else {
      for (const attempt of mappingAttempts) {
        const successfulOutcomes = attempt.outcomes as readonly Extract<MappingOutcome, { readonly ok: true }>[];
        rowsBySink.set(attempt.sink, successfulOutcomes.map(({ row }) => row));
      }
    }

    const writeBatch = (rows: ReadonlyMap<string, readonly unknown[]>) =>
      Promise.allSettled(this.sinkList.map(({ adapter }) =>
        adapter.writeBatch(pending, rows.get(adapter.name)!, this.writerEpoch, source)));
    const statusesFrom = async (
      attempts: readonly PromiseSettledResult<Awaited<ReturnType<SinkBinding['adapter']['writeBatch']>>>[],
    ): Promise<Map<string, SinkProgress>> => {
      const statuses = new Map<string, SinkProgress>();
      for (let index = 0; index < this.sinkList.length; index += 1) {
        const { adapter } = this.sinkList[index]!;
        const attempt = attempts[index]!;
        if (attempt.status === 'fulfilled') {
          const checkpoint = attempt.value.checkpoint;
          const complete = [...target].every(([partition, next]) =>
            (checkpoint.nextOffsets.get(partition) ?? 0n) >= next);
          statuses.set(adapter.name, {
            sink: adapter.name,
            confirmed: complete,
            checkpoint,
            lagByPartition: lag(target, checkpoint),
            insertedRows: attempt.value.insertedRows,
            ...(!complete && {
              error: new KafkaLakehouseError(
                'INVALID_CHECKPOINT',
                `Sink ${adapter.name} returned before the batch offsets were durable`,
              ),
            }),
          });
        } else {
          let checkpoint = before.get(adapter.name);
          try {
            checkpoint = await adapter.checkpoint(source);
          } catch {
            // Keep the last known durable checkpoint when this refresh is unavailable.
          }
          statuses.set(adapter.name, {
            sink: adapter.name,
            confirmed: false,
            ...(checkpoint && { checkpoint }),
            lagByPartition: lag(target, checkpoint),
            error: attempt.reason,
          });
        }
      }
      return statuses;
    };

    let attempts = await writeBatch(rowsBySink);
    let statuses = await statusesFrom(attempts);
    if ([...statuses.values()].some(({ confirmed }) => !confirmed) && !skipped) {
      this.latestStatuses = statuses;
      const failures = [...statuses.values()]
        .filter(({ confirmed }) => !confirmed)
        .map(({ sink, error }) => ({
          sink,
          error: error ?? new Error(`Sink ${sink} did not confirm the batch`),
        }));
      let decision: 'retry' | 'skip';
      try {
        decision = await this.onPoisonBatch?.({ records: pending, failures }) ?? 'retry';
      } catch (cause) {
        throw new SinkFanoutError(statuses, { cause });
      }
      if (decision === 'skip') {
        const skippedRows = new Map(this.sinkList.map(({ adapter }) => [
          adapter.name,
          pending.map(() => SKIPPED_ROW),
        ]));
        attempts = await writeBatch(skippedRows);
        statuses = await statusesFrom(attempts);
      }
    }
    this.latestStatuses = statuses;
    if ([...statuses.values()].some(({ confirmed }) => !confirmed)) {
      throw new SinkFanoutError(statuses);
    }

    const partitions = [...target.keys()];
    const safeOffsets = new Map(partitions.map((partition) => [
      partition,
      lowestNextOffset(
        [...statuses.values()].map(({ checkpoint }) => checkpoint!),
        partition,
      ),
    ]));
    return { source, statuses, targetOffsets: target, safeOffsets };
  }
}
