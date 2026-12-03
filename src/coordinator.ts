import { KafkaLakehouseError } from './errors.js';
import { deduplicateBatch } from './batch.js';
import { lowestNextOffset, offsetBigInt, resolveSource } from './checkpoint.js';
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
}

export class SinkFanoutError extends KafkaLakehouseError {
  readonly statuses: ReadonlyMap<string, SinkProgress>;

  constructor(statuses: ReadonlyMap<string, SinkProgress>) {
    const failed = [...statuses.values()].filter(({ confirmed }) => !confirmed)
      .map(({ sink }) => sink);
    super(
      'SINK_COMMIT_FAILED',
      `Kafka batch was not confirmed by every sink: ${failed.join(', ')}`,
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
  private latestStatuses = new Map<string, SinkProgress>();

  constructor(
    private readonly source: KafkaSource,
    sinks: readonly SinkBinding[],
    writerEpochOrOptions: bigint | KafkaLakehouseSinkOptions = 0n,
  ) {
    const writerEpoch = typeof writerEpochOrOptions === 'bigint'
      ? writerEpochOrOptions
      : writerEpochOrOptions.writerEpoch ?? 0n;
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

    const attempts = await Promise.allSettled(this.sinkList.map(async ({ adapter, mapRecord }) => {
      const rows = await Promise.all(unique.map((record) => mapRecord(record, source)));
      return adapter.writeBatch(unique, rows, this.writerEpoch, source);
    }));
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
