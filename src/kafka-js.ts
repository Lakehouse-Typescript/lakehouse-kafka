import { offsetBigInt } from './checkpoint.js';
import { KafkaLakehouseError } from './errors.js';
import type { KafkaGroupOffset } from './kafka-offset-committer.js';
import {
  kafkaSinkConsumerEvents,
  runKafkaSink,
  type KafkaSinkBatchContext,
  type KafkaSinkConsumerEvents,
  type KafkaSinkConsumerLike,
  type KafkaSinkRunnerOptions,
} from './kafka-sink-runner.js';
import type { KafkaHeaders, OffsetBounds } from './types.js';
import type { KafkaLakehouseSink } from './coordinator.js';

export interface KafkaJsMessageLike {
  readonly key?: Uint8Array | string | null;
  readonly value: Uint8Array | string | null;
  readonly offset: string;
  readonly timestamp?: string;
  readonly headers?: KafkaHeaders;
}

export interface KafkaJsBatchLike {
  readonly topic: string;
  readonly partition: number;
  /** KafkaJS includes this at runtime, though its public Batch type omits it. */
  readonly fetchedOffset?: string;
  readonly messages: readonly KafkaJsMessageLike[];
}

export interface KafkaJsEachBatchLike {
  readonly batch: KafkaJsBatchLike;
  readonly isRunning: () => boolean;
  readonly isStale: () => boolean;
  readonly resolveOffset: (offset: string) => void;
  readonly heartbeat: () => Promise<void>;
}

/** Structural subset of the KafkaJS Consumer API used by this package. */
export interface KafkaJsConsumerLike {
  connect(): Promise<void>;
  subscribe(options: { readonly topic: string; readonly fromBeginning?: boolean }): Promise<void>;
  run(options: {
    readonly autoCommit: false;
    readonly eachBatchAutoResolve: false;
    readonly partitionsConsumedConcurrently?: number;
    readonly eachBatch: (payload: KafkaJsEachBatchLike) => Promise<void>;
  }): Promise<void>;
  commitOffsets(offsets: readonly KafkaGroupOffset[]): Promise<void>;
  seek(options: { readonly topic: string; readonly partition: number; readonly offset: string }): void;
  stop?(): Promise<void>;
  disconnect(): Promise<void>;
}

interface KafkaJsEventConsumerLike {
  readonly events?: {
    readonly GROUP_JOIN?: string;
    readonly REBALANCING?: string;
    readonly END_BATCH_PROCESS?: string;
    readonly CRASH?: string;
  };
  on?: (event: string, listener: (event: unknown) => void | Promise<void>) => unknown;
  off?: (event: string, listener: (event: unknown) => void | Promise<void>) => unknown;
  removeListener?: (event: string, listener: (event: unknown) => void | Promise<void>) => unknown;
}

export interface KafkaJsTopicOffsetLike {
  readonly partition: number;
  readonly offset: string;
  readonly low?: string;
  readonly high?: string;
}

export interface KafkaJsAdminLike {
  fetchTopicOffsets(topic: string): Promise<readonly KafkaJsTopicOffsetLike[]>;
  fetchTopicOffsetsByTimestamp?(topic: string, timestamp: number): Promise<readonly {
    readonly partition: number;
    readonly offset: string;
  }[]>;
}

export type KafkaJsRunnerOptions = KafkaSinkRunnerOptions;

function payloadOf(event: unknown): Record<string, unknown> | undefined {
  if (typeof event !== 'object' || event === null) return undefined;
  const envelope = event as Record<string, unknown>;
  const payload = 'payload' in envelope ? envelope.payload : event;
  return typeof payload === 'object' && payload !== null
    ? payload as Record<string, unknown>
    : undefined;
}

class KafkaJsConsumerAdapter implements KafkaSinkConsumerLike {
  readonly managed: boolean;
  readonly events: KafkaSinkConsumerEvents;
  private readonly eventConsumer: KafkaJsEventConsumerLike;

  constructor(private readonly consumer: KafkaJsConsumerLike) {
    this.eventConsumer = consumer as unknown as KafkaJsEventConsumerLike;
    this.managed = typeof consumer.stop === 'function';
    const hasListeners = typeof this.eventConsumer.on === 'function';
    const events: KafkaSinkConsumerEvents = {
      ...(hasListeners && this.eventConsumer.events?.GROUP_JOIN
        ? { partitionsAssigned: kafkaSinkConsumerEvents.partitionsAssigned }
        : {}),
      ...(hasListeners && this.eventConsumer.events?.REBALANCING
        ? { rebalancing: kafkaSinkConsumerEvents.rebalancing }
        : {}),
      ...(hasListeners && this.eventConsumer.events?.END_BATCH_PROCESS
        ? { batchProcessed: kafkaSinkConsumerEvents.batchProcessed }
        : {}),
      ...(hasListeners && this.eventConsumer.events?.CRASH
        ? { failure: kafkaSinkConsumerEvents.failure }
        : {}),
    };
    this.events = events;
  }

  connect(): Promise<void> {
    return this.consumer.connect();
  }

  subscribe(options: { readonly topic: string; readonly fromBeginning?: boolean }): Promise<void> {
    return this.consumer.subscribe(options);
  }

  consume(options: {
    readonly partitionsConsumedConcurrently?: number;
    readonly eachBatch: (payload: KafkaSinkBatchContext) => Promise<void>;
  }): Promise<void> {
    return this.consumer.run({
      autoCommit: false,
      eachBatchAutoResolve: false,
      ...(options.partitionsConsumedConcurrently === undefined
        ? {}
        : { partitionsConsumedConcurrently: options.partitionsConsumedConcurrently }),
      eachBatch: (payload) => options.eachBatch({
        batch: payload.batch,
        isRunning: payload.isRunning,
        isStale: payload.isStale,
        resolveThrough: payload.resolveOffset,
        heartbeat: payload.heartbeat,
      }),
    });
  }

  commitOffsets(offsets: readonly KafkaGroupOffset[]): Promise<void> {
    return this.consumer.commitOffsets(offsets);
  }

  seek(options: { readonly topic: string; readonly partition: number; readonly offset: string }): void {
    this.consumer.seek(options);
  }

  stop(): Promise<void> {
    return this.consumer.stop?.() ?? Promise.resolve();
  }

  disconnect(): Promise<void> {
    return this.consumer.disconnect();
  }

  on(event: string, listener: (event: unknown) => void | Promise<void>): () => void {
    const sourceEvent = this.sourceEvent(event);
    const mappedListener = event === kafkaSinkConsumerEvents.failure
      ? (value: unknown) => {
        const payload = payloadOf(value);
        return listener({
          payload: {
            error: payload?.error,
            fatal: payload?.restart === false,
          },
        });
      }
      : listener;
    const registration = this.eventConsumer.on?.(sourceEvent, mappedListener);
    if (typeof registration === 'function') {
      return registration as () => void;
    }
    if (this.eventConsumer.off) {
      return () => { this.eventConsumer.off?.(sourceEvent, mappedListener); };
    }
    if (this.eventConsumer.removeListener) {
      return () => { this.eventConsumer.removeListener?.(sourceEvent, mappedListener); };
    }
    throw new KafkaLakehouseError(
      'INVALID_ARGUMENT',
      `The ${event} listener must support removal`,
    );
  }

  private sourceEvent(event: string): string {
    const sourceEvent = event === kafkaSinkConsumerEvents.partitionsAssigned
      ? this.eventConsumer.events?.GROUP_JOIN
      : event === kafkaSinkConsumerEvents.rebalancing
        ? this.eventConsumer.events?.REBALANCING
        : event === kafkaSinkConsumerEvents.batchProcessed
          ? this.eventConsumer.events?.END_BATCH_PROCESS
          : event === kafkaSinkConsumerEvents.failure
            ? this.eventConsumer.events?.CRASH
            : undefined;
    if (!sourceEvent) {
      throw new KafkaLakehouseError('INVALID_ARGUMENT', `Unsupported KafkaJS event: ${event}`);
    }
    return sourceEvent;
  }
}

/** Runs a lakehouse sink with a KafkaJS consumer. */
export function runKafkaJsSink(
  consumer: KafkaJsConsumerLike,
  sink: KafkaLakehouseSink,
  options: KafkaJsRunnerOptions = {},
): Promise<void> {
  return runKafkaSink(new KafkaJsConsumerAdapter(consumer), sink, options);
}

export function kafkaJsOffsetBounds(
  admin: KafkaJsAdminLike,
): (topic: string) => Promise<readonly OffsetBounds[]> {
  return async (topic) => (await admin.fetchTopicOffsets(topic)).map((value) => ({
    partition: value.partition,
    low: offsetBigInt(value.low ?? '0'),
    high: offsetBigInt(value.high ?? value.offset),
  }));
}

export function kafkaJsOffsetsAtTimestamp(
  admin: KafkaJsAdminLike,
): NonNullable<KafkaSinkRunnerOptions['fetchOffsetsAtTimestamp']> {
  return async (topic, timestamp) => {
    const fetch = admin.fetchTopicOffsetsByTimestamp;
    if (!fetch) {
      throw new TypeError('The KafkaJS admin client does not support timestamp offset lookups');
    }
    if (typeof timestamp !== 'bigint' || timestamp < 0n ||
      timestamp > BigInt(Number.MAX_SAFE_INTEGER)) {
      throw new KafkaLakehouseError(
        'INVALID_ARGUMENT',
        'Timestamp must be a non-negative safe integer number of milliseconds',
      );
    }
    const offsets = await fetch.call(admin, topic, Number(timestamp));
    return offsets.map(({ partition, offset }) => {
      if (!Number.isSafeInteger(partition) || partition < 0 ||
        typeof offset !== 'string' || !/^(?:-1|\d+)$/u.test(offset)) {
        throw new KafkaLakehouseError('INVALID_ARGUMENT', `Invalid timestamp offset: ${offset}`);
      }
      return { partition, offset: BigInt(offset) };
    });
  };
}
