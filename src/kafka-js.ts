import { KafkaLakehouseError } from './errors.js';
import { offsetBigInt } from './checkpoint.js';
import { SinkFanoutError, type KafkaLakehouseSink, type FanoutResult } from './coordinator.js';
import { createBatchBuffer } from './kafka-batch-buffer.js';
import { createKafkaOffsetCommitter } from './kafka-offset-committer.js';
import { KafkaPartitionProgress } from './kafka-partition-progress.js';
import {
  hasPartitionCheckpoint,
  minimumCheckpoint,
  replaceCheckpoints,
  sourceIdentityKey,
  startOffset,
  validateBounds,
} from './kafka-offsets.js';
import type {
  KafkaOffset,
  KafkaRecord,
  KafkaHeaders,
  OffsetBounds,
  ResolvedKafkaSource,
  SinkCheckpoint,
} from './types.js';
import type { KafkaGroupOffset } from './kafka-offset-committer.js';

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

interface ResolvedKafkaJsRunnerOptions {
  readonly initialOffset: 'earliest' | 'latest';
  readonly maxBatchWaitMs: number;
  readonly maxBufferedRecords: number;
  readonly offsetBoundsCheckIntervalMs: number;
  readonly sourceIdentityCheckIntervalMs: number;
  readonly partitionsConsumedConcurrently: number;
}

function resolveRunnerOptions(options: KafkaJsRunnerOptions): ResolvedKafkaJsRunnerOptions {
  const initialOffset = options.initialOffset ??
    (options.fromBeginning === false ? 'latest' : 'earliest');
  const maxBatchWaitMs = options.maxBatchWaitMs ?? 60_000;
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

  return {
    initialOffset,
    maxBatchWaitMs,
    maxBufferedRecords,
    offsetBoundsCheckIntervalMs,
    sourceIdentityCheckIntervalMs,
    partitionsConsumedConcurrently,
  };
}

type CleanupAction = () => void | Promise<void>;

async function collectCleanupErrors(actions: readonly CleanupAction[]): Promise<unknown[]> {
  const errors: unknown[] = [];
  for (const action of actions) {
    try {
      await action();
    } catch (error) {
      errors.push(error);
    }
  }
  return errors;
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
  const {
    initialOffset,
    maxBatchWaitMs,
    maxBufferedRecords,
    offsetBoundsCheckIntervalMs,
    sourceIdentityCheckIntervalMs,
    partitionsConsumedConcurrently,
  } = resolveRunnerOptions(options);
  let source: ResolvedKafkaSource = await sink.resolveSource();
  if (options.signal?.aborted) {
    return;
  }
  const partitionProgress = new KafkaPartitionProgress();
  let assignmentError: unknown;
  let assignmentPromise: Promise<void> = Promise.resolve();
  let removeGroupJoinListener: (() => void) | undefined;
  let removeRebalancingListener: (() => void) | undefined;
  let removeBatchProcessListener: (() => void) | undefined;
  let removeCrashListener: (() => void) | undefined;
  let batchBuffer: ReturnType<typeof createBatchBuffer> | undefined;
  let sourceIdentityCheckedAt = Date.now();
  let sourceRefreshPromise: Promise<boolean> | undefined;
  let resolveFatalCrash!: (error: unknown) => void;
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
  const offsetCommitter = createKafkaOffsetCommitter(consumer, notifyError);
  let assignmentGeneration = 0;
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
    let pendingBoundsRequest: {
      readonly promise: Promise<readonly OffsetBounds[]>;
      readonly checkpoints: ReadonlyMap<string, SinkCheckpoint>;
    } | undefined;
    const getBounds = async (
      force: boolean,
      assignedPartitions: readonly number[],
    ): Promise<readonly OffsetBounds[] | undefined> => {
      if (!options.fetchOffsetBounds) {
        return undefined;
      }
      const partitionScope = new Set(assignedPartitions);
      const fresh = currentBounds !== undefined &&
        Date.now() - boundsRefreshedAt < offsetBoundsCheckIntervalMs;
      if (!force && fresh) {
        validateBounds(
          currentCheckpoints,
          currentBounds!,
          initialOffset,
          options.initialOffsets,
          false,
          partitionScope,
        );
        return currentBounds;
      }
      const request = pendingBoundsRequest ??= {
        promise: options.fetchOffsetBounds(source.topic),
        checkpoints: new Map(currentCheckpoints),
      };
      try {
        const bounds = await request.promise;
        if (pendingBoundsRequest === request) {
          currentBounds = bounds;
          boundsRefreshedAt = Date.now();
          pendingBoundsRequest = undefined;
        }
        // Low watermarks only move forward, so compare them with current sink
        // progress. High watermarks may be stale while the request is in flight.
        validateBounds(
          currentCheckpoints,
          bounds,
          initialOffset,
          options.initialOffsets,
          false,
          partitionScope,
        );
        validateBounds(
          request.checkpoints,
          bounds,
          initialOffset,
          options.initialOffsets,
          true,
          partitionScope,
          false,
        );
        return bounds;
      } catch (error) {
        if (pendingBoundsRequest === request) {
          pendingBoundsRequest = undefined;
        }
        throw error;
      }
    };
    batchBuffer = createBatchBuffer({
      sink,
      source: () => source,
      maxWaitMs: maxBatchWaitMs,
      maxRecords: maxBufferedRecords,
      checkpoints: currentCheckpoints,
      commitOffsets: (offsets) => offsetCommitter.commit(offsets),
      onProgress: options.onProgress
        ? async (result) => {
          try {
            await options.onProgress!(result);
          } catch (error) {
            void notifyError(error);
          }
        }
        : undefined,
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
        const generation = assignmentGeneration;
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
        if (generation !== assignmentGeneration) {
          return true;
        }
        const checkpoints = await sink.checkpoints(latest);
        if (generation !== assignmentGeneration) {
          return true;
        }
        source = latest;
        replaceCheckpoints(currentCheckpoints, checkpoints);
        currentBounds = undefined;
        boundsRefreshedAt = 0;
        if (joiningPartitions !== undefined) {
          return true;
        }
        const assigned = new Set(joiningPartitions ?? partitionProgress.assignmentStarts().keys());
        if (activePartition !== undefined) assigned.add(activePartition);
        const bounds = await getBounds(true, [...assigned]);
        if (generation !== assignmentGeneration) {
          return true;
        }
        partitionProgress.clearAssignment();
        for (const partition of assigned) {
          const safeStart = startOffset(
            currentCheckpoints,
            partition,
            initialOffset,
            bounds,
            options.initialOffsets?.get(partition),
          );
          partitionProgress.assign(partition, safeStart);
          consumer.seek({ topic: source.topic, partition, offset: safeStart.toString() });
        }
        await options.onAssignment?.(partitionProgress.assignmentStarts());
        if (generation === assignmentGeneration) {
          await offsetCommitter.assign(
            source.topic,
            partitionProgress.assignmentStarts(),
          );
        }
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
    const canListen = typeof eventConsumer.on === 'function';
    const groupJoinEvent = eventConsumer.events?.GROUP_JOIN;
    if (groupJoinEvent && canListen) {
      const onGroupJoin = (event: unknown): Promise<void> => {
        const generation = ++assignmentGeneration;
        assignmentError = undefined;
        partitionProgress.clearAssignment();
        offsetCommitter.revoke();
        assignmentPromise = assignmentPromise.then(async () => {
          if (generation !== assignmentGeneration) {
            return;
          }
          assignmentError = undefined;
          partitionProgress.clearAssignment();
          const joiningPartitions = groupAssignment(event, source.topic);
          await refreshSourceIdentity(true, undefined, joiningPartitions);
          if (generation !== assignmentGeneration) {
            return;
          }
          const checkpoints = await sink.checkpoints(source);
          if (generation !== assignmentGeneration) {
            return;
          }
          replaceCheckpoints(currentCheckpoints, checkpoints);
          const assignedPartitions = groupAssignment(event, source.topic);
          const bounds = await getBounds(true, assignedPartitions);
          if (generation !== assignmentGeneration) {
            return;
          }
          for (const partition of assignedPartitions) {
            const safeStart = startOffset(
              checkpoints,
              partition,
              initialOffset,
              bounds,
              options.initialOffsets?.get(partition),
            );
            partitionProgress.assign(partition, safeStart);
            consumer.seek({
              topic: source.topic,
              partition,
              offset: safeStart.toString(),
            });
          }
          await options.onAssignment?.(partitionProgress.assignmentStarts());
          if (generation === assignmentGeneration) {
            await offsetCommitter.assign(
              source.topic,
              partitionProgress.assignmentStarts(),
            );
          }
        }).catch((error: unknown) => {
          if (generation !== assignmentGeneration) {
            return;
          }
          assignmentError = error;
          if (managedConsumer && isFatalRunnerError(error)) {
            resolveFatalCrash(error);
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
      const rebalancingEvent = eventConsumer.events?.REBALANCING;
      if (rebalancingEvent && canListen) {
        const onRebalancing = () => {
          assignmentGeneration += 1;
          assignmentError = undefined;
          partitionProgress.clearAssignment();
          offsetCommitter.revoke();
        };
        removeRebalancingListener = registerConsumerListener(
          consumer,
          rebalancingEvent,
          onRebalancing,
        );
      }
    }
    const endBatchProcessEvent = eventConsumer.events?.END_BATCH_PROCESS;
    if (endBatchProcessEvent && canListen) {
      const onEndBatchProcess = (event: unknown) => {
        const payload = batchProcessPayload(event);
        if (payload?.topic !== source.topic ||
          typeof payload.partition !== 'number' ||
          typeof payload.lastOffset !== 'string' ||
          typeof payload.batchSize !== 'number') {
          return;
        }
        const partition = payload.partition;
        const durableNext = minimumCheckpoint(
          currentCheckpoints,
          partition,
          partitionProgress.assignmentStart(partition) ?? 0n,
        );
        partitionProgress.onProcessedBatchEnd(partition, {
          ...(typeof payload.firstOffset === 'string' && { firstOffset: payload.firstOffset }),
          lastOffset: payload.lastOffset,
          batchSize: payload.batchSize,
          durableNext,
        });
      };
      removeBatchProcessListener = registerConsumerListener(
        consumer,
        endBatchProcessEvent,
        onEndBatchProcess,
      );
    }
    const crashEvent = eventConsumer.events?.CRASH;
    if (managedConsumer && crashEvent && canListen) {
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
          const bounds = await getBounds(false, [batch.partition]);
          if (!isRunning() || isStale() || sourceIdentityKey(source) !== batchSourceKey) {
            return;
          }
          const partitionHasCheckpoint = hasPartitionCheckpoint(currentCheckpoints, batch.partition);
          const assignedStart = partitionProgress.assignmentStart(batch.partition) ??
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
          const fetchedOffset = batch.fetchedOffset === undefined
            ? firstOffset
            : offsetBigInt(batch.fetchedOffset);
          if (!partitionHasCheckpoint && initialOffset === 'latest' && fetchedOffset < safeStart) {
            if (!partitionProgress.hasSought(batch.partition, safeStart)) {
              partitionProgress.markSought(batch.partition, safeStart);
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
          const filteredNext = partitionProgress.filteredNext(batch.partition, safeStart)!;
          if (fetchedOffset > safeStart && fetchedOffset > filteredNext &&
            !partitionProgress.hasSought(batch.partition, safeStart)) {
            partitionProgress.markSought(batch.partition, safeStart);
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
            partitionProgress.advanceFilteredNext(batch.partition, durableNext);
            partitionProgress.recordCompletedBatch(batch.partition, batch.messages.length, durableNext);
          }
        } catch (error) {
          if (managedConsumer && isFatalRunnerError(error)) {
            resolveFatalCrash(error);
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
    } else {
      await assignmentPromise;
      if (assignmentError !== undefined) {
        throw assignmentError;
      }
    }
  } catch (error) {
    hasPrimaryError = true;
    batchBuffer?.close(error);
    await notifyError(error);
    throw error;
  } finally {
    const cleanupActions: CleanupAction[] = [];
    if (managedConsumer) {
      cleanupActions.push(() => consumer.stop?.());
    }
    cleanupActions.push(
      () => removeGroupJoinListener?.(),
      () => removeRebalancingListener?.(),
      () => removeBatchProcessListener?.(),
      () => removeCrashListener?.(),
      () => offsetCommitter.close(),
      () => consumer.disconnect(),
    );
    const cleanupErrors = await collectCleanupErrors(cleanupActions);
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
