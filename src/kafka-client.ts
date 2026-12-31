import {
  DEFAULT_MAX_BUFFERED_RECORDS,
  kafkaSinkConsumerEvents,
  runKafkaSink,
  type KafkaSinkBatch,
  type KafkaSinkBatchContext,
  type KafkaSinkConsumeOptions,
  type KafkaSinkConsumerLike,
  type KafkaSinkRunnerOptions,
} from './kafka-sink-runner.js';
import type { KafkaLakehouseSink } from './coordinator.js';
import type { KafkaHeaderValue, KafkaHeaders, OffsetBounds } from './types.js';

export interface KafkaPlatformAdminLike {
  readonly topics: {
    fetchOffsetBounds(topic: string): Promise<readonly OffsetBounds[]>;
    fetchOffsetsAtTimestamp?(topic: string, timestamp: bigint): Promise<readonly {
      readonly partition: number;
      readonly offset: bigint;
    }[]>;
  };
}

export function kafkaPlatformOffsetBounds(
  admin: KafkaPlatformAdminLike,
): (topic: string) => Promise<readonly OffsetBounds[]> {
  return (topic) => admin.topics.fetchOffsetBounds(topic);
}

export function kafkaPlatformOffsetsAtTimestamp(
  admin: KafkaPlatformAdminLike,
): NonNullable<KafkaSinkRunnerOptions['fetchOffsetsAtTimestamp']> {
  return (topic, timestamp) => {
    const fetch = admin.topics.fetchOffsetsAtTimestamp;
    if (!fetch) {
      throw new TypeError('The Kafka Platform client does not support timestamp offset lookups');
    }
    return fetch.call(admin.topics, topic, timestamp);
  };
}

export interface KafkaClientConsumerOptions {
  readonly groupProtocol?: 'classic' | 'consumer';
  readonly partitionAssignmentStrategy?: 'range' | 'roundrobin' | 'sticky' | 'cooperative-sticky';
  readonly partitionAssignmentStrategies?: readonly ('range' | 'roundrobin' | 'sticky' | 'cooperative-sticky')[];
  readonly groupInstanceId?: string;
  readonly rackId?: string;
  readonly groupRemoteAssignor?: string;
  readonly sessionTimeoutMs?: number;
  readonly rebalanceTimeoutMs?: number;
  readonly maxPollIntervalMs?: number;
  readonly heartbeatIntervalMs?: number;
  readonly fetchMaxWaitMs?: number;
  readonly fetchRetryTimeoutMs?: number;
  readonly fetchMinBytes?: number;
  readonly fetchMaxBytes?: number;
  readonly partitionFetchMaxBytes?: number;
  readonly maxPollRecords?: number;
  readonly isolationLevel?: 'read_uncommitted' | 'read_committed';
}

export interface KafkaClientPartition {
  readonly topic: string;
  readonly partition: number;
}

export interface KafkaClientHeader {
  readonly key: string;
  readonly value: Uint8Array | null;
}

export interface KafkaClientRecord {
  readonly topic: string;
  readonly partition: number;
  readonly offset: bigint;
  readonly timestamp: bigint;
  readonly key: Uint8Array | null;
  readonly value: Uint8Array | null;
  readonly headers: readonly KafkaClientHeader[];
}

export interface KafkaClientOffsetCommit extends KafkaClientPartition {
  readonly offset: bigint;
  readonly leaderEpoch?: number;
  readonly metadata?: string | null;
}

export interface KafkaClientRebalanceListener {
  readonly onPartitionsRevoked?: (partitions: readonly KafkaClientPartition[]) => void | Promise<void>;
  readonly onPartitionsAssigned?: (partitions: readonly KafkaClientPartition[]) => void | Promise<void>;
  readonly onPartitionsLost?: (partitions: readonly KafkaClientPartition[]) => void | Promise<void>;
}

export interface KafkaClientNativeConsumerOptions extends KafkaClientConsumerOptions {
  readonly groupId: string;
  readonly autoOffsetReset: 'earliest' | 'latest';
  readonly enableAutoCommit?: false;
  readonly rebalanceListener: KafkaClientRebalanceListener;
}

export interface KafkaClientConsumerLike {
  readonly assignment: readonly KafkaClientPartition[];
  subscribe(topics: readonly string[]): void | Promise<void>;
  poll(options?: { readonly signal?: AbortSignal }): Promise<readonly KafkaClientRecord[]>;
  seek(partition: KafkaClientPartition, offset: bigint, leaderEpoch?: number): Promise<void>;
  commit(offsets?: readonly KafkaClientOffsetCommit[]): Promise<void>;
  close(): Promise<void>;
}

export interface KafkaClientLike {
  readonly admin?: unknown;
  consumer(options: KafkaClientNativeConsumerOptions): KafkaClientConsumerLike;
}

export interface KafkaClientRunnerOptions extends Omit<KafkaSinkRunnerOptions, 'signal'> {
  readonly signal: AbortSignal;
  /** Consumer group and fetch settings from Kafka Platform. Auto-commit is always disabled. */
  readonly consumerOptions?: KafkaClientConsumerOptions;
}

type NativeEvents = typeof kafkaSinkConsumerEvents[keyof typeof kafkaSinkConsumerEvents];
type NativeListener = (event: unknown) => void | Promise<void>;

function partitionKey(topic: string, partition: number): string {
  return `${topic}\u0000${partition}`;
}

function kafkaHeaders(headers: readonly KafkaClientHeader[]): KafkaHeaders | undefined {
  if (headers.length === 0) return undefined;
  const values = new Map<string, (Uint8Array | null)[]>();
  for (const header of headers) {
    const keyValues = values.get(header.key) ?? [];
    keyValues.push(header.value);
    values.set(header.key, keyValues);
  }
  return Object.fromEntries([...values].map(([key, entries]) => [
    key,
    entries.length === 1 ? entries[0] : entries,
  ])) as Readonly<Record<string, KafkaHeaderValue>>;
}

function kafkaBatch(records: readonly KafkaClientRecord[], fetchedOffset: bigint): KafkaSinkBatch {
  const first = records[0]!;
  const messages = records.map((record) => {
    const headers = kafkaHeaders(record.headers);
    return {
      key: record.key,
      value: record.value,
      offset: record.offset.toString(),
      timestamp: record.timestamp.toString(),
      ...(headers && { headers }),
    };
  });
  return {
    topic: first.topic,
    partition: first.partition,
    fetchedOffset: fetchedOffset.toString(),
    messages,
  };
}

function groupAssignment(assignment: readonly KafkaClientPartition[]): Record<string, number[]> {
  const result = Object.create(null) as Record<string, number[]>;
  for (const { topic, partition } of assignment) {
    (result[topic] ??= []).push(partition);
  }
  return result;
}

function nativeConsumerOptions(
  options: KafkaClientConsumerOptions | undefined,
  groupId: string,
  autoOffsetReset: 'earliest' | 'latest',
  rebalanceListener: KafkaClientRebalanceListener,
): KafkaClientNativeConsumerOptions {
  const safeOptions = { ...options } as Record<string, unknown>;
  // Keep safety-critical fields under the runner's control, even for JavaScript callers.
  delete safeOptions.groupId;
  delete safeOptions.autoOffsetReset;
  delete safeOptions.enableAutoCommit;
  delete safeOptions.autoCommitIntervalMs;
  delete safeOptions.rebalanceListener;
  return {
    ...(safeOptions as KafkaClientConsumerOptions),
    groupId,
    autoOffsetReset,
    enableAutoCommit: false,
    rebalanceListener,
  };
}

/** Presents Kafka Platform polling through the internal sink consumer port. */
class KafkaClientConsumerAdapter implements KafkaSinkConsumerLike {
  readonly managed = true;
  readonly events = kafkaSinkConsumerEvents;

  private readonly listeners = new Map<NativeEvents, Set<NativeListener>>();
  private readonly pollController = new AbortController();
  private readonly runSignal: AbortSignal;
  private readonly pendingSeekOffsets = new Map<string, bigint>();
  private readonly pendingSeeks: Promise<void>[] = [];
  private runTask: Promise<void> | undefined;
  private runActive = false;
  private stopRequested = false;
  private closed = false;
  private currentGeneration = 0;

  constructor(
    private readonly consumer: KafkaClientConsumerLike,
    signal: AbortSignal,
  ) {
    this.runSignal = AbortSignal.any([signal, this.pollController.signal]);
  }

  async connect(): Promise<void> {
    // Kafka Platform connects lazily when the first poll starts.
  }

  async subscribe(options: { readonly topic: string }): Promise<void> {
    await this.consumer.subscribe([options.topic]);
  }

  on(event: string, listener: NativeListener): this {
    const listeners = this.listenersFor(event);
    listeners.add(listener);
    return this;
  }

  off(event: string, listener: NativeListener): this {
    this.listenersFor(event).delete(listener);
    return this;
  }

  async commitOffsets(offsets: readonly { readonly topic: string; readonly partition: number; readonly offset: string }[]): Promise<void> {
    await this.consumer.commit(offsets.map(({ topic, partition, offset }) => ({
      topic,
      partition,
      offset: BigInt(offset),
    })));
  }

  seek(options: { readonly topic: string; readonly partition: number; readonly offset: string }): void {
    const key = partitionKey(options.topic, options.partition);
    const offset = BigInt(options.offset);
    this.pendingSeekOffsets.set(key, offset);
    const seek = this.consumer.seek({ topic: options.topic, partition: options.partition }, offset);
    this.pendingSeeks.push(seek);
    void seek.catch(() => {});
  }

  async stop(): Promise<void> {
    if (this.stopRequested) {
      await this.runTask;
      return;
    }
    this.stopRequested = true;
    this.pollController.abort();
    await this.runTask;
  }

  async disconnect(): Promise<void> {
    if (this.closed) return;
    await this.stop();
    await this.consumer.close();
    this.closed = true;
  }

  async consume(options: KafkaSinkConsumeOptions): Promise<void> {
    if (this.runTask || this.closed) {
      throw new Error('The Kafka Platform consumer adapter can only run once');
    }
    this.runActive = true;
    this.runTask = this.consumeLoop(options);
  }

  private listenersFor(event: string): Set<NativeListener> {
    if (!Object.values(kafkaSinkConsumerEvents).some((value) => value === event)) {
      throw new Error(`Unsupported consumer event: ${event}`);
    }
    const typedEvent = event as NativeEvents;
    let listeners = this.listeners.get(typedEvent);
    if (!listeners) {
      listeners = new Set();
      this.listeners.set(typedEvent, listeners);
    }
    return listeners;
  }

  private async emit(event: NativeEvents, payload?: unknown): Promise<void> {
    const envelope = payload === undefined ? {} : { payload };
    for (const listener of this.listeners.get(event) ?? []) {
      await listener(envelope);
    }
  }

  async onPartitionsRevoked(partitions: readonly KafkaClientPartition[] = []): Promise<void> {
    this.currentGeneration += 1;
    for (const { topic, partition } of partitions) {
      this.pendingSeekOffsets.delete(partitionKey(topic, partition));
    }
    await this.emit(kafkaSinkConsumerEvents.rebalancing, undefined);
  }

  async onPartitionsAssigned(): Promise<void> {
    this.currentGeneration += 1;
    await this.emit(kafkaSinkConsumerEvents.partitionsAssigned, {
      memberAssignment: groupAssignment(this.consumer.assignment),
    });
  }

  private async drainSeeks(): Promise<void> {
    if (this.pendingSeeks.length === 0) return;
    const seeks = this.pendingSeeks.splice(0);
    await Promise.all(seeks);
  }

  private async consumeLoop(options: KafkaSinkConsumeOptions): Promise<void> {
    const concurrency = options.partitionsConsumedConcurrently ?? 4;
    try {
      while (!this.stopRequested && !this.runSignal.aborted) {
        await this.drainSeeks();
        const records = await this.consumer.poll({ signal: this.runSignal });
        const generation = this.currentGeneration;
        const byPartition = new Map<string, KafkaClientRecord[]>();
        for (const record of records) {
          const key = partitionKey(record.topic, record.partition);
          const batch = byPartition.get(key) ?? [];
          batch.push(record);
          byPartition.set(key, batch);
        }
        // Claim each partition's fetch position when the poll returns. A later seek
        // belongs to the next poll, even if it repeats the same offset.
        const batches = [...byPartition].map(([key, partitionRecords]) => {
          const fetchedOffset = this.pendingSeekOffsets.get(key) ?? partitionRecords[0]!.offset;
          this.pendingSeekOffsets.delete(key);
          return { key, partitionRecords, fetchedOffset };
        });
        // Assignment callbacks can queue asynchronous seeks while poll is running.
        await this.drainSeeks();
        for (let start = 0; start < batches.length; start += concurrency) {
          const group = batches.slice(start, start + concurrency);
          // The next group cannot arrive until these writes finish. Flush once
          // every partition has buffered its records or returned without queuing.
          const waiting = new Set(group.map(({ key }) => key));
          const settled = await Promise.allSettled(group.map(async ({ key, partitionRecords, fetchedOffset }) => {
            const isStale = () => generation !== this.currentGeneration || this.pendingSeekOffsets.has(key);
            const ready = () => {
              if (waiting.delete(key) && waiting.size === 0) void options.flush();
            };
            if (isStale()) return ready();
            const first = partitionRecords[0]!;
            const batch = kafkaBatch(partitionRecords, fetchedOffset);
            const payload: KafkaSinkBatchContext = {
              batch,
              isRunning: () => this.runActive,
              isStale,
              resolveThrough: () => {},
              heartbeat: async () => {},
              onBuffered: ready,
            };
            await options.eachBatch(payload).finally(ready);
            if (isStale()) return;
            await this.emit(kafkaSinkConsumerEvents.batchProcessed, {
              topic: first.topic,
              partition: first.partition,
              firstOffset: first.offset.toString(),
              lastOffset: partitionRecords.at(-1)!.offset.toString(),
              batchSize: partitionRecords.length,
            });
          }));
          const failed = settled.find((result): result is PromiseRejectedResult => result.status === 'rejected');
          if (failed) throw failed.reason;
        }
      }
    } catch (error) {
      if (!this.stopRequested && !this.runSignal.aborted) {
        try {
          await this.emit(kafkaSinkConsumerEvents.failure, { error, fatal: true });
        } catch {
          // Keep the consumer failure as the primary error.
        }
      }
    } finally {
      this.runActive = false;
    }
  }
}

/** Runs the lakehouse sink with Kafka Platform's consumer and manual commits. */
export async function runKafkaClientSink(
  client: KafkaClientLike,
  sink: KafkaLakehouseSink,
  options: KafkaClientRunnerOptions,
): Promise<void> {
  if (options.signal.aborted) return;
  const source = await sink.resolveSource();
  if (options.signal.aborted) return;
  const initialOffset = options.initialOffset ??
    (options.fromBeginning === false ? 'latest' : 'earliest');
  const nativeAutoOffsetReset = initialOffset === 'earliest' ? 'earliest' : 'latest';
  const adapterHolder: { value?: KafkaClientConsumerAdapter } = {};
  const rebalanceListener: KafkaClientRebalanceListener = {
    onPartitionsRevoked: (partitions) => adapterHolder.value?.onPartitionsRevoked(partitions),
    onPartitionsLost: (partitions) => adapterHolder.value?.onPartitionsRevoked(partitions),
    onPartitionsAssigned: () => adapterHolder.value?.onPartitionsAssigned(),
  };
  const consumer = client.consumer(nativeConsumerOptions(
    {
      ...options.consumerOptions,
      maxPollRecords: options.consumerOptions?.maxPollRecords ??
        Math.min(options.maxBufferedRecords ?? DEFAULT_MAX_BUFFERED_RECORDS, 20_000),
    },
    source.groupId,
    nativeAutoOffsetReset,
    rebalanceListener,
  ));
  const adapter = new KafkaClientConsumerAdapter(consumer, options.signal);
  adapterHolder.value = adapter;
  let runError: unknown;
  let runFailed = false;
  try {
    const adminTopics = (client.admin as {
      readonly topics?: object;
    } | undefined)?.topics;
    const timestampLookup = (adminTopics as {
      readonly fetchOffsetsAtTimestamp?: NonNullable<KafkaSinkRunnerOptions['fetchOffsetsAtTimestamp']>;
    } | undefined)?.fetchOffsetsAtTimestamp;
    const fetchOffsetsAtTimestamp = options.fetchOffsetsAtTimestamp ??
      (timestampLookup && adminTopics
        ? (topic: string, timestamp: bigint) => timestampLookup.call(adminTopics, topic, timestamp)
        : undefined);
    await runKafkaSink(adapter, sink, {
      ...options,
      ...(fetchOffsetsAtTimestamp && { fetchOffsetsAtTimestamp }),
    }, source);
  } catch (error) {
    runError = error;
    runFailed = true;
  }
  const cleanupErrors: unknown[] = [];
  for (const cleanup of [() => adapter.stop(), () => adapter.disconnect()]) {
    try {
      await cleanup();
    } catch (error) {
      cleanupErrors.push(error);
    }
  }
  if (runFailed) throw runError;
  if (cleanupErrors.length > 0) throw cleanupErrors[0];
}
