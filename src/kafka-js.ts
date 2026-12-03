import { KafkaLakehouseError } from './errors.js';
import { offsetBigInt } from './checkpoint.js';
import { SinkFanoutError, type KafkaLakehouseSink, type FanoutResult } from './coordinator.js';
import type {
  KafkaOffset,
  KafkaRecord,
  KafkaHeaders,
  OffsetBounds,
  ResolvedKafkaSource,
  SinkCheckpoint,
} from './types.js';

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
  commitOffsets(offsets: readonly {
    readonly topic: string;
    readonly partition: number;
    readonly offset: string;
  }[]): Promise<void>;
  seek(options: { readonly topic: string; readonly partition: number; readonly offset: string }): void;
  stop?(): Promise<void>;
  disconnect(): Promise<void>;
}

interface KafkaJsEventConsumerLike {
  readonly events?: {
    readonly GROUP_JOIN?: string;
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
}

export interface KafkaJsRunnerOptions {
  readonly initialOffset?: 'earliest' | 'latest';
  /** Explicit starting offsets for selected partitions on a new source. */
  readonly initialOffsets?: ReadonlyMap<number, KafkaOffset>;
  readonly fromBeginning?: boolean;
  readonly signal?: AbortSignal;
  readonly fetchOffsetBounds?: (topic: string) => Promise<readonly OffsetBounds[]>;
  readonly offsetBoundsCheckIntervalMs?: number;
  readonly sourceIdentityCheckIntervalMs?: number;
  readonly maxBatchWaitMs?: number;
  readonly maxBufferedRecords?: number;
  readonly partitionsConsumedConcurrently?: number;
  readonly onProgress?: (result: FanoutResult) => void | Promise<void>;
  readonly onAssignment?: (starts: ReadonlyMap<number, bigint>) => void | Promise<void>;
  readonly onError?: (error: unknown) => void | Promise<void>;
}

function registerConsumerListener(
  consumer: KafkaJsConsumerLike,
  event: string,
  listener: (event: unknown) => void | Promise<void>,
): () => void {
  const eventConsumer = consumer as unknown as KafkaJsEventConsumerLike;
  const registration = eventConsumer.on?.(event, listener);
  if (typeof registration === 'function') {
    return registration as () => void;
  }
  if (eventConsumer.off) {
    return () => { eventConsumer.off?.(event, listener); };
  }
  if (eventConsumer.removeListener) {
    return () => { eventConsumer.removeListener?.(event, listener); };
  }
  throw new KafkaLakehouseError(
    'INVALID_ARGUMENT',
    `The ${event} listener must support removal`,
  );
}

function waitForAbortOrFatalCrash(
  signal: AbortSignal,
  fatalCrash: Promise<unknown>,
): Promise<void> {
  if (signal.aborted) {
    return Promise.resolve();
  }
  return new Promise((resolve, reject) => {
    let settled = false;
    const onAbort = () => {
      settled = true;
      signal.removeEventListener('abort', onAbort);
      resolve();
    };
    signal.addEventListener('abort', onAbort, { once: true });
    void fatalCrash.then((error) => {
      if (settled) {
        return;
      }
      settled = true;
      signal.removeEventListener('abort', onAbort);
      reject(error);
    });
  });
}

function crashPayload(event: unknown): { readonly error?: unknown; readonly restart?: unknown } | undefined {
  if (typeof event !== 'object' || event === null || !('payload' in event)) {
    return undefined;
  }
  const payload = event.payload;
  if (typeof payload !== 'object' || payload === null) {
    return undefined;
  }
  return payload as { readonly error?: unknown; readonly restart?: unknown };
}

function batchProcessPayload(event: unknown): Record<string, unknown> | undefined {
  if (typeof event !== 'object' || event === null || !('payload' in event)) {
    return undefined;
  }
  const payload = event.payload;
  return typeof payload === 'object' && payload !== null
    ? payload as Record<string, unknown>
    : undefined;
}

function minimumCheckpoint(
  checkpoints: ReadonlyMap<string, SinkCheckpoint>,
  partition: number,
  initialOffset = 0n,
): bigint {
  let minimum: bigint | undefined;
  for (const checkpoint of checkpoints.values()) {
    const next = checkpoint.nextOffsets.get(partition) ?? initialOffset;
    if (minimum === undefined || next < minimum) {
      minimum = next;
    }
  }
  return minimum ?? initialOffset;
}

function sourceIdentityKey(source: ResolvedKafkaSource): string {
  return `${source.sourceId}\u0000${source.topicIdentity}`;
}

function hasPartitionCheckpoint(
  checkpoints: ReadonlyMap<string, SinkCheckpoint>,
  partition: number,
): boolean {
  return [...checkpoints.values()].some(({ nextOffsets }) => nextOffsets.has(partition));
}

function startOffset(
  checkpoints: ReadonlyMap<string, SinkCheckpoint>,
  partition: number,
  initialOffset: 'earliest' | 'latest',
  bounds: readonly OffsetBounds[] | undefined,
  explicitOffset?: KafkaOffset,
): bigint {
  const partitionBounds = bounds?.find(({ partition: value }) => value === partition);
  let fallback = explicitOffset === undefined ? undefined : offsetBigInt(explicitOffset);
  if (fallback === undefined && initialOffset === 'latest') {
    const hasMissingCheckpoint = [...checkpoints.values()].some(
      ({ nextOffsets }) => !nextOffsets.has(partition),
    );
    if (!partitionBounds && (!hasPartitionCheckpoint(checkpoints, partition) || hasMissingCheckpoint)) {
      throw new KafkaLakehouseError(
        'INVALID_ARGUMENT',
        `Offset bounds are required to start new partition ${partition} at the latest offset`,
      );
    }
    fallback = partitionBounds?.high ?? 0n;
  }
  if (fallback === undefined) {
    fallback = partitionBounds?.low ?? 0n;
  }
  return minimumCheckpoint(checkpoints, partition, fallback);
}

function recordsFromBatch(batch: KafkaJsBatchLike): KafkaRecord[] {
  return batch.messages.map((message) => ({
    topic: batch.topic,
    partition: batch.partition,
    offset: message.offset,
    ...(message.key !== undefined && { key: message.key }),
    value: message.value,
    ...(message.timestamp !== undefined && { timestamp: message.timestamp }),
    ...(message.headers && { headers: message.headers }),
  }));
}

function validateBounds(
  checkpoints: ReadonlyMap<string, SinkCheckpoint>,
  bounds: readonly OffsetBounds[],
  initialOffset: 'earliest' | 'latest',
  initialOffsets?: ReadonlyMap<number, KafkaOffset>,
  checkHighWatermark = true,
): void {
  for (const bound of bounds) {
    const committed = startOffset(
      checkpoints,
      bound.partition,
      initialOffset,
      bounds,
      initialOffsets?.get(bound.partition),
    );
    if (committed < bound.low) {
      throw new KafkaLakehouseError(
        'OFFSET_RETENTION_GAP',
        `Partition ${bound.partition} retains offsets from ${bound.low}, ` +
          `but the lowest sink checkpoint is ${committed}`,
      );
    }
    if (checkHighWatermark && committed > bound.high) {
      throw new KafkaLakehouseError(
        'OFFSET_REGRESSION',
        `Partition ${bound.partition} ends at ${bound.high}, ` +
          `but the lowest sink checkpoint is ${committed}`,
      );
    }
  }
}

function updateCheckpoints(
  current: Map<string, SinkCheckpoint>,
  statuses: ReadonlyMap<string, { readonly checkpoint?: SinkCheckpoint }>,
): void {
  for (const [sink, status] of statuses) {
    if (status.checkpoint) {
      current.set(sink, status.checkpoint);
    }
  }
}

function replaceCheckpoints(
  target: Map<string, SinkCheckpoint>,
  source: ReadonlyMap<string, SinkCheckpoint>,
): void {
  target.clear();
  for (const [sink, checkpoint] of source) {
    target.set(sink, checkpoint);
  }
}

async function reportError(
  callback: ((error: unknown) => void | Promise<void>) | undefined,
  error: unknown,
): Promise<void> {
  try {
    await callback?.(error);
  } catch {
    // Preserve the consumer or sink error that triggered the notification.
  }
}

const FATAL_RUNNER_ERROR_CODES = new Set([
  'BROKER_OFFSET_AHEAD',
  'BROKER_OFFSET_BEHIND',
  'CHECKPOINT_EXPIRED',
  'DELTA_TRANSACTION_RETENTION',
  'INVALID_ARGUMENT',
  'INVALID_CHECKPOINT',
  'OFFSET_REGRESSION',
  'OFFSET_RETENTION_GAP',
  'TOPIC_RECREATED',
  'UNINITIALIZED_TABLE',
  'WRITER_FENCED',
]);

function isFatalRunnerError(error: unknown): boolean {
  if (error instanceof SinkFanoutError) {
    return [...error.statuses.values()].some(({ error: sinkError }) =>
      isFatalRunnerError(sinkError));
  }
  return error instanceof KafkaLakehouseError && FATAL_RUNNER_ERROR_CODES.has(error.code);
}

interface BufferedBatch {
  readonly payload: KafkaJsEachBatchLike;
  readonly records: readonly KafkaRecord[];
}

interface PendingBatch extends BufferedBatch {
  readonly resolve: () => void;
  readonly reject: (error: unknown) => void;
}

interface BatchBufferOptions {
  readonly consumer: KafkaJsConsumerLike;
  readonly sink: KafkaLakehouseSink;
  readonly source: () => ResolvedKafkaSource;
  readonly maxWaitMs: number;
  readonly maxRecords: number;
  readonly onProgress?: ((result: FanoutResult) => void | Promise<void>) | undefined;
  readonly checkpoints: Map<string, SinkCheckpoint>;
}

function createBatchBuffer({
  consumer,
  sink,
  source,
  maxWaitMs,
  maxRecords,
  onProgress,
  checkpoints,
}: BatchBufferOptions): {
  enqueue(batch: BufferedBatch): Promise<void>;
  flush(): Promise<void>;
  close(error: unknown): void;
} {
  const pending: PendingBatch[] = [];
  let pendingRecords = 0;
  let timer: ReturnType<typeof setTimeout> | undefined;
  let activeFlush: Promise<void> | undefined;
  let closedError: unknown;

  const schedule = () => {
    if (timer !== undefined || maxWaitMs === 0 || pending.length === 0) {
      return;
    }
    timer = setTimeout(() => {
      timer = undefined;
      void flush();
    }, maxWaitMs);
  };

  const flushEntries = async (entries: readonly PendingBatch[]) => {
    const ready = entries.filter(({ payload }) => payload.isRunning() && !payload.isStale());
    if (ready.length === 0) {
      for (const entry of entries) entry.resolve();
      return;
    }
    try {
      const records = ready.flatMap(({ records: values }) => values);
      const batchSource = source();
      let result: FanoutResult;
      const heartbeatPayload = ready[0]?.payload;
      let heartbeatFailed = false;
      let heartbeatFailure: unknown;
      let heartbeatInFlight: Promise<void> | undefined;
      const heartbeatTimer = setInterval(() => {
        if (!heartbeatPayload || heartbeatInFlight || heartbeatFailed) {
          return;
        }
        heartbeatInFlight = heartbeatPayload.heartbeat()
          .catch((error: unknown) => {
            heartbeatFailed = true;
            heartbeatFailure = error;
          })
          .finally(() => {
            heartbeatInFlight = undefined;
          });
      }, 1_000);
      try {
        result = await sink.processBatch(records, { source: batchSource, checkpoints });
      } catch (error) {
        if (error instanceof SinkFanoutError) {
          updateCheckpoints(checkpoints, error.statuses);
        }
        throw error;
      } finally {
        clearInterval(heartbeatTimer);
        if (heartbeatInFlight) {
          await heartbeatInFlight;
        }
      }
      if (heartbeatFailed) {
        throw heartbeatFailure;
      }
      updateCheckpoints(checkpoints, result.statuses);
      await onProgress?.(result);

      const commits = new Map<number, string>();
      for (const { payload } of ready) {
        if (!payload.isRunning() || payload.isStale()) {
          continue;
        }
        const { batch } = payload;
        const finalMessage = batch.messages.at(-1)!;
        const safeOffset = result.safeOffsets.get(batch.partition);
        const minimumBatchNext = offsetBigInt(finalMessage.offset) + 1n;
        if (safeOffset === undefined || safeOffset < minimumBatchNext) {
          throw new KafkaLakehouseError(
            'INVALID_CHECKPOINT',
            'Lakehouse sinks did not confirm the full Kafka batch; group offset was not committed',
          );
        }
        payload.resolveOffset(finalMessage.offset);
        const previous = commits.get(batch.partition);
        if (previous === undefined || safeOffset > BigInt(previous)) {
          commits.set(batch.partition, safeOffset.toString());
        }
      }

      if (commits.size > 0) {
        await Promise.all(ready.map(({ payload }) => payload.heartbeat()));
        await consumer.commitOffsets([...commits].map(([partition, offset]) => ({
          topic: batchSource.topic,
          partition,
          offset,
        })));
      }
      for (const entry of entries) entry.resolve();
    } catch (error) {
      for (const entry of entries) entry.reject(error);
    }
  };

  const flush = async (): Promise<void> => {
    if (activeFlush) {
      await activeFlush;
      if (pending.length > 0) {
        return flush();
      }
      return;
    }
    if (timer !== undefined) {
      clearTimeout(timer);
      timer = undefined;
    }
    if (pending.length === 0) {
      return;
    }
    const entries = pending.splice(0);
    pendingRecords = 0;
    activeFlush = flushEntries(entries).finally(() => {
      activeFlush = undefined;
      if (pending.length > 0) {
        if (pendingRecords >= maxRecords || maxWaitMs === 0) {
          void flush();
        } else {
          schedule();
        }
      }
    });
    return activeFlush;
  };

  return {
    enqueue(batch) {
      if (closedError !== undefined) {
        return Promise.reject(closedError);
      }
      const promise = new Promise<void>((resolve, reject) => {
        pending.push({ ...batch, resolve, reject });
      });
      pendingRecords += batch.records.length;
      if (pendingRecords >= maxRecords || maxWaitMs === 0) {
        void flush();
      } else {
        schedule();
      }
      return promise;
    },
    flush,
    close(error) {
      closedError = error;
      if (timer !== undefined) {
        clearTimeout(timer);
        timer = undefined;
      }
      for (const entry of pending.splice(0)) {
        entry.reject(error);
      }
      pendingRecords = 0;
    },
  };
}

function groupAssignment(event: unknown, topic: string): number[] {
  if (typeof event !== 'object' || event === null) {
    return [];
  }
  const envelope = event as { payload?: unknown; memberAssignment?: unknown };
  const payload = typeof envelope.payload === 'object' && envelope.payload !== null
    ? envelope.payload as { memberAssignment?: unknown }
    : envelope;
  const assignment = payload.memberAssignment;
  if (!assignment || typeof assignment !== 'object' || Array.isArray(assignment)) {
    return [];
  }
  const partitions = (assignment as Record<string, unknown>)[topic];
  if (!Array.isArray(partitions)) {
    return [];
  }
  return partitions.filter((partition): partition is number =>
    Number.isSafeInteger(partition) && partition >= 0);
}

/** Adapts a KafkaJS consumer lifecycle to the independent sink coordinator. */
export async function runKafkaJsSink(
  consumer: KafkaJsConsumerLike,
  sink: KafkaLakehouseSink,
  options: KafkaJsRunnerOptions = {},
): Promise<void> {
  const managedConsumer = typeof consumer.stop === 'function';
  if (managedConsumer && !options.signal) {
    throw new KafkaLakehouseError(
      'INVALID_ARGUMENT',
      'KafkaJS consumers require an AbortSignal to control their lifetime',
    );
  }
  if (options.signal?.aborted) {
    return;
  }
  const initialOffset = options.initialOffset ??
    (options.fromBeginning === false ? 'latest' : 'earliest');
  const maxBatchWaitMs = options.maxBatchWaitMs ?? 1_000;
  const maxBufferedRecords = options.maxBufferedRecords ?? 5_000;
  const offsetBoundsCheckIntervalMs = options.offsetBoundsCheckIntervalMs ?? 30_000;
  const sourceIdentityCheckIntervalMs = options.sourceIdentityCheckIntervalMs ?? 0;
  const partitionsConsumedConcurrently = options.partitionsConsumedConcurrently ?? 4;
  if (!Number.isSafeInteger(maxBatchWaitMs) || maxBatchWaitMs < 0) {
    throw new KafkaLakehouseError('INVALID_ARGUMENT', 'maxBatchWaitMs must be a non-negative integer');
  }
  if (!Number.isSafeInteger(maxBufferedRecords) || maxBufferedRecords < 1) {
    throw new KafkaLakehouseError('INVALID_ARGUMENT', 'maxBufferedRecords must be a positive integer');
  }
  if (!Number.isSafeInteger(offsetBoundsCheckIntervalMs) || offsetBoundsCheckIntervalMs < 1) {
    throw new KafkaLakehouseError(
      'INVALID_ARGUMENT',
      'offsetBoundsCheckIntervalMs must be a positive integer',
    );
  }
  if (!Number.isSafeInteger(sourceIdentityCheckIntervalMs) || sourceIdentityCheckIntervalMs < 0) {
    throw new KafkaLakehouseError(
      'INVALID_ARGUMENT',
      'sourceIdentityCheckIntervalMs must be a non-negative integer',
    );
  }
  if (!Number.isSafeInteger(partitionsConsumedConcurrently) || partitionsConsumedConcurrently < 1) {
    throw new KafkaLakehouseError(
      'INVALID_ARGUMENT',
      'partitionsConsumedConcurrently must be a positive integer',
    );
  }
  for (const [partition, offset] of options.initialOffsets ?? []) {
    if (!Number.isSafeInteger(partition) || partition < 0) {
      throw new KafkaLakehouseError('INVALID_ARGUMENT', `Invalid initial partition: ${partition}`);
    }
    offsetBigInt(offset);
  }
  let source: ResolvedKafkaSource = await sink.resolveSource();
  if (options.signal?.aborted) {
    return;
  }
  const sought = new Set<string>();
  const assignmentStarts = new Map<number, bigint>();
  const filteredNextOffsets = new Map<number, bigint>();
  const completedBatchEnds = new Map<number, { batchSize: number; durableNext: bigint }>();
  let assignmentError: unknown;
  let assignmentPromise: Promise<void> = Promise.resolve();
  let removeGroupJoinListener: (() => void) | undefined;
  let removeBatchProcessListener: (() => void) | undefined;
  let removeCrashListener: (() => void) | undefined;
  let batchBuffer: ReturnType<typeof createBatchBuffer> | undefined;
  let sourceIdentityCheckedAt = Date.now();
  let sourceRefreshPromise: Promise<boolean> | undefined;
  let resolveFatalCrash: ((error: unknown) => void) | undefined;
  const fatalCrash = new Promise<unknown>((resolve) => {
    resolveFatalCrash = resolve;
  });
  let hasPrimaryError = false;
  const reportedErrors = new WeakSet<object>();
  const notifyError = async (error: unknown): Promise<void> => {
    if (typeof error === 'object' && error !== null) {
      if (reportedErrors.has(error)) {
        return;
      }
      reportedErrors.add(error);
    }
    await reportError(options.onError, error);
  };
  try {
    await consumer.connect();
    await consumer.subscribe({
      topic: source.topic,
      fromBeginning: initialOffset === 'earliest',
    });
    const initialCheckpoints = await sink.checkpoints(source);
    const currentCheckpoints = new Map(initialCheckpoints);
    let currentBounds: readonly OffsetBounds[] | undefined;
    let boundsRefreshedAt = 0;
    let pendingBoundsRequest: Promise<readonly OffsetBounds[]> | undefined;
    const getBounds = async (force = false): Promise<readonly OffsetBounds[] | undefined> => {
      if (!options.fetchOffsetBounds) {
        return undefined;
      }
      const fresh = currentBounds !== undefined &&
        Date.now() - boundsRefreshedAt < offsetBoundsCheckIntervalMs;
      if (!force && fresh) {
        validateBounds(
          currentCheckpoints,
          currentBounds!,
          initialOffset,
          options.initialOffsets,
          false,
        );
        return currentBounds;
      }
      const request = pendingBoundsRequest ??= options.fetchOffsetBounds(source.topic);
      try {
        const bounds = await request;
        if (pendingBoundsRequest === request) {
          currentBounds = bounds;
          boundsRefreshedAt = Date.now();
          pendingBoundsRequest = undefined;
        }
        validateBounds(currentCheckpoints, bounds, initialOffset, options.initialOffsets);
        return bounds;
      } catch (error) {
        if (pendingBoundsRequest === request) {
          pendingBoundsRequest = undefined;
        }
        throw error;
      }
    };
    batchBuffer = createBatchBuffer({
      consumer,
      sink,
      source: () => source,
      maxWaitMs: maxBatchWaitMs,
      maxRecords: maxBufferedRecords,
      checkpoints: currentCheckpoints,
      onProgress: options.onProgress,
    });
    const refreshSourceIdentity = async (
      force: boolean,
      activePartition?: number,
      joiningPartitions?: readonly number[],
    ): Promise<boolean> => {
      if (!force && sourceRefreshPromise) {
        return sourceRefreshPromise;
      }
      const previous = sourceRefreshPromise ?? Promise.resolve(false);
      const request = previous.then(async () => {
        if (!force && Date.now() - sourceIdentityCheckedAt < sourceIdentityCheckIntervalMs) {
          return false;
        }
        const latest = await sink.resolveSource();
        sourceIdentityCheckedAt = Date.now();
        if (latest.sourceId === source.sourceId && latest.topicIdentity === source.topicIdentity) {
          source = latest;
          return false;
        }
        await batchBuffer!.flush();
        const checkpoints = await sink.checkpoints(latest);
        source = latest;
        replaceCheckpoints(currentCheckpoints, checkpoints);
        currentBounds = undefined;
        boundsRefreshedAt = 0;
        if (joiningPartitions !== undefined) {
          return true;
        }
        const bounds = await getBounds(true);
        const assigned = new Set(joiningPartitions ?? assignmentStarts.keys());
        if (activePartition !== undefined) assigned.add(activePartition);
        assignmentStarts.clear();
        sought.clear();
        completedBatchEnds.clear();
        for (const partition of assigned) {
          const safeStart = startOffset(
            currentCheckpoints,
            partition,
            initialOffset,
            bounds,
            options.initialOffsets?.get(partition),
          );
          assignmentStarts.set(partition, safeStart);
          filteredNextOffsets.set(partition, safeStart);
          sought.add(`${partition}:${safeStart}`);
          consumer.seek({ topic: source.topic, partition, offset: safeStart.toString() });
        }
        await options.onAssignment?.(new Map(assignmentStarts));
        return true;
      });
      sourceRefreshPromise = request;
      try {
        return await request;
      } finally {
        if (sourceRefreshPromise === request) {
          sourceRefreshPromise = undefined;
        }
      }
    };
    const eventConsumer = consumer as unknown as KafkaJsEventConsumerLike;
    const groupJoinEvent = eventConsumer.events?.GROUP_JOIN;
    if (groupJoinEvent && eventConsumer.on) {
      const onGroupJoin = (event: unknown): Promise<void> => {
        assignmentPromise = assignmentPromise.then(async () => {
          assignmentError = undefined;
          assignmentStarts.clear();
          sought.clear();
          completedBatchEnds.clear();
          const joiningPartitions = groupAssignment(event, source.topic);
          await refreshSourceIdentity(true, undefined, joiningPartitions);
          const checkpoints = await sink.checkpoints(source);
          replaceCheckpoints(currentCheckpoints, checkpoints);
          const bounds = await getBounds(true);
          for (const partition of groupAssignment(event, source.topic)) {
            const safeStart = startOffset(
              checkpoints,
              partition,
              initialOffset,
              bounds,
              options.initialOffsets?.get(partition),
            );
            assignmentStarts.set(partition, safeStart);
            filteredNextOffsets.set(partition, safeStart);
            const seekKey = `${partition}:${safeStart}`;
            sought.add(seekKey);
            consumer.seek({
              topic: source.topic,
              partition,
              offset: safeStart.toString(),
            });
          }
          await options.onAssignment?.(new Map(assignmentStarts));
        }).catch((error: unknown) => {
          assignmentError = error;
          if (managedConsumer && isFatalRunnerError(error)) {
            resolveFatalCrash?.(error);
          }
          return notifyError(error);
        });
        return assignmentPromise;
      };
      removeGroupJoinListener = registerConsumerListener(
        consumer,
        groupJoinEvent,
        onGroupJoin,
      );
    }
    const endBatchProcessEvent = eventConsumer.events?.END_BATCH_PROCESS;
    if (endBatchProcessEvent && eventConsumer.on) {
      const onEndBatchProcess = (event: unknown) => {
        const payload = batchProcessPayload(event);
        if (payload?.topic !== source.topic ||
          typeof payload.partition !== 'number' ||
          typeof payload.lastOffset !== 'string' ||
          typeof payload.batchSize !== 'number') {
          return;
        }
        const partition = payload.partition;
        const currentPosition = filteredNextOffsets.get(partition);
        if (currentPosition === undefined) {
          return;
        }
        const filteredNext = offsetBigInt(payload.lastOffset) + 1n;
        const durableNext = minimumCheckpoint(
          currentCheckpoints,
          partition,
          assignmentStarts.get(partition) ?? 0n,
        );
        if (payload.batchSize === 0) {
          if (payload.firstOffset === currentPosition.toString() && filteredNext > currentPosition) {
            filteredNextOffsets.set(partition, filteredNext);
          }
          return;
        }
        const completedBatch = completedBatchEnds.get(partition);
        completedBatchEnds.delete(partition);
        if (completedBatch && completedBatch.batchSize === payload.batchSize &&
          durableNext >= completedBatch.durableNext &&
          durableNext >= currentPosition && filteredNext > completedBatch.durableNext) {
          filteredNextOffsets.set(partition, filteredNext);
        }
      };
      removeBatchProcessListener = registerConsumerListener(
        consumer,
        endBatchProcessEvent,
        onEndBatchProcess,
      );
    }
    const crashEvent = eventConsumer.events?.CRASH;
    if (managedConsumer && crashEvent && eventConsumer.on) {
      const onCrash = (event: unknown) => {
        const payload = crashPayload(event);
        if (payload?.restart === false) {
          resolveFatalCrash?.(payload.error ?? new Error(
            'KafkaJS stopped after a non-retriable consumer crash',
          ));
        }
      };
      removeCrashListener = registerConsumerListener(consumer, crashEvent, onCrash);
    }
    if (options.signal?.aborted) {
      return;
    }
    const runPromise = consumer.run({
      autoCommit: false,
      eachBatchAutoResolve: false,
      partitionsConsumedConcurrently,
      eachBatch: async (payload) => {
        try {
          const { batch, isRunning, isStale } = payload;
          await assignmentPromise;
          if (assignmentError !== undefined) {
            throw assignmentError;
          }
          if (!isRunning() || isStale() || batch.messages.length === 0) {
            return;
          }
          if (await refreshSourceIdentity(false, batch.partition)) {
            return;
          }
          if (!isRunning() || isStale()) {
            return;
          }
          const batchSourceKey = sourceIdentityKey(source);
          if (batch.topic !== source.topic) {
            throw new KafkaLakehouseError(
              'INVALID_ARGUMENT',
              `KafkaJS delivered ${batch.topic}; this sink subscribes to ${source.topic}`,
            );
          }
          const bounds = await getBounds();
          if (!isRunning() || isStale() || sourceIdentityKey(source) !== batchSourceKey) {
            return;
          }
          const partitionHasCheckpoint = hasPartitionCheckpoint(currentCheckpoints, batch.partition);
          const assignedStart = assignmentStarts.get(batch.partition) ??
            startOffset(
              currentCheckpoints,
              batch.partition,
              initialOffset,
              bounds,
              options.initialOffsets?.get(batch.partition),
            );
          const safeStart = partitionHasCheckpoint
            ? minimumCheckpoint(currentCheckpoints, batch.partition, assignedStart)
            : assignedStart;
          const firstOffset = offsetBigInt(batch.messages[0]!.offset);
          const seekKey = `${batch.partition}:${safeStart}`;
          const fetchedOffset = batch.fetchedOffset === undefined
            ? firstOffset
            : offsetBigInt(batch.fetchedOffset);
          if (!partitionHasCheckpoint && initialOffset === 'latest' && fetchedOffset < safeStart) {
            if (!sought.has(seekKey)) {
              sought.add(seekKey);
              consumer.seek({
                topic: batch.topic,
                partition: batch.partition,
                offset: safeStart.toString(),
              });
              return;
            }
            throw new KafkaLakehouseError(
              'BROKER_OFFSET_BEHIND',
              `KafkaJS still fetches partition ${batch.partition} from ${fetchedOffset} ` +
                `after seeking to its initial offset ${safeStart}`,
            );
          }
          const filteredNext = filteredNextOffsets.get(batch.partition) ?? safeStart;
          if (fetchedOffset > safeStart && fetchedOffset > filteredNext && !sought.has(seekKey)) {
            sought.add(seekKey);
            consumer.seek({
              topic: batch.topic,
              partition: batch.partition,
              offset: safeStart.toString(),
            });
            return;
          }
          if (fetchedOffset > safeStart && fetchedOffset > filteredNext) {
            throw new KafkaLakehouseError(
              'BROKER_OFFSET_AHEAD',
              `KafkaJS still fetches partition ${batch.partition} from ${fetchedOffset} ` +
                `after seeking to durable sink offset ${safeStart}; no offsets were committed`,
            );
          }
          await payload.heartbeat();
          if (!isRunning() || isStale() || sourceIdentityKey(source) !== batchSourceKey) {
            return;
          }
          await batchBuffer!.enqueue({ payload, records: recordsFromBatch(batch) });
          if (isRunning() && !isStale() && sourceIdentityKey(source) === batchSourceKey) {
            const durableNext = minimumCheckpoint(currentCheckpoints, batch.partition, safeStart);
            const previousFilteredNext = filteredNextOffsets.get(batch.partition) ?? safeStart;
            if (durableNext > previousFilteredNext) {
              filteredNextOffsets.set(batch.partition, durableNext);
            }
            completedBatchEnds.set(batch.partition, {
              batchSize: batch.messages.length,
              durableNext,
            });
          }
        } catch (error) {
          if (managedConsumer && isFatalRunnerError(error)) {
            resolveFatalCrash?.(error);
            return;
          }
          await notifyError(error);
          throw error;
        }
      },
    });
    await runPromise;
    if (managedConsumer) {
      await waitForAbortOrFatalCrash(options.signal!, fatalCrash);
    }
  } catch (error) {
    hasPrimaryError = true;
    batchBuffer?.close(error);
    await notifyError(error);
    throw error;
  } finally {
    const cleanupErrors: unknown[] = [];
    try {
      if (managedConsumer) {
        await consumer.stop?.();
      }
    } catch (error) {
      cleanupErrors.push(error);
    }
    try {
      removeGroupJoinListener?.();
    } catch (error) {
      cleanupErrors.push(error);
    }
    try {
      removeBatchProcessListener?.();
    } catch (error) {
      cleanupErrors.push(error);
    }
    try {
      removeCrashListener?.();
    } catch (error) {
      cleanupErrors.push(error);
    }
    try {
      await consumer.disconnect();
    } catch (error) {
      cleanupErrors.push(error);
    }
    if (!hasPrimaryError && cleanupErrors.length > 0) {
      // Preserve cleanup failures when no earlier consumer or sink error exists.
      // eslint-disable-next-line no-unsafe-finally
      throw cleanupErrors[0];
    }
  }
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
