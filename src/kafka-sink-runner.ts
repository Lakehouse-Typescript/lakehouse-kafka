import { KafkaLakehouseError } from './errors.js';
import {
  resolveDestinationRetry,
  type DestinationRetryEvent,
  type DestinationRetryOptions,
  type ResolvedDestinationRetryOptions,
} from './destination-retry.js';
import { offsetBigInt } from './checkpoint.js';
import { offsetPartition } from './offset-utils.js';
import { SinkFanoutError, type KafkaLakehouseSink, type FanoutResult } from './coordinator.js';
import { createBatchBuffer } from './kafka-batch-buffer.js';
import { createKafkaOffsetCommitter } from './kafka-offset-committer.js';
import { KafkaPartitionProgress } from './kafka-partition-progress.js';
import { requiresCheckpointReview } from './write-outcome.js';
import {
  indexBounds,
  minimumCheckpoint,
  needsInitialPosition,
  replaceCheckpoints,
  sameSourceIdentity,
  startOffset,
  validateBounds,
} from './kafka-offsets.js';
import type {
  KafkaHeaders,
  KafkaOffset,
  KafkaRecord,
  OffsetBounds,
  ResolvedKafkaSource,
  SinkCheckpoint,
} from './types.js';
import type { KafkaGroupOffset } from './kafka-offset-committer.js';

export interface KafkaSinkMessage {
  readonly key?: Uint8Array | string | null;
  readonly value: Uint8Array | string | null;
  readonly offset: string;
  readonly timestamp?: string;
  readonly headers?: KafkaHeaders;
}

export interface KafkaSinkBatch {
  readonly topic: string;
  readonly partition: number;
  readonly fetchedOffset?: string;
  readonly messages: readonly KafkaSinkMessage[];
}

export interface KafkaSinkBatchContext {
  readonly batch: KafkaSinkBatch;
  readonly isRunning: () => boolean;
  readonly isStale: () => boolean;
  readonly resolveThrough: (offset: string) => void;
  readonly heartbeat: () => Promise<void>;
}

export interface KafkaSinkConsumerEvents {
  readonly partitionsAssigned?: string;
  readonly rebalancing?: string;
  readonly batchProcessed?: string;
  readonly failure?: string;
}

export const kafkaSinkConsumerEvents = {
  partitionsAssigned: 'sink:partitions-assigned',
  rebalancing: 'sink:rebalancing',
  batchProcessed: 'sink:batch-processed',
  failure: 'sink:failure',
} as const;

export type KafkaSinkInitialOffset = 'earliest' | 'latest' | `by_duration:${string}`;

const durationPattern = /^P(?:(\d+)D)?(?:T(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)(?:[.,](\d{1,9}))?S)?)?$/i;

function initialOffsetTimestamp(initialOffset: KafkaSinkInitialOffset): bigint {
  const duration = initialOffset.slice('by_duration:'.length);
  if (duration.length > 128) {
    throw new KafkaLakehouseError('INVALID_ARGUMENT', 'initialOffset by_duration exceeds the supported length');
  }
  const match = durationPattern.exec(duration);
  if (!match) {
    throw new KafkaLakehouseError(
      'INVALID_ARGUMENT',
      'initialOffset by_duration must use a non-negative ISO-8601 duration such as PT15M or P2DT3H',
    );
  }
  const [, daysValue, hoursValue, minutesValue, secondsValue, fractionValue] = match;
  const hasDay = daysValue !== undefined;
  const hasHours = hoursValue !== undefined;
  const hasMinutes = minutesValue !== undefined;
  const hasSeconds = secondsValue !== undefined;
  if ((!hasDay && !hasHours && !hasMinutes && !hasSeconds) ||
    (/[t]/iu.test(duration) && !hasHours && !hasMinutes && !hasSeconds)) {
    throw new KafkaLakehouseError('INVALID_ARGUMENT', 'initialOffset by_duration must include a time unit');
  }
  const durationNanoseconds = (BigInt(daysValue ?? '0') * 86_400n +
    BigInt(hoursValue ?? '0') * 3_600n + BigInt(minutesValue ?? '0') * 60n +
    BigInt(secondsValue ?? '0')) * 1_000_000_000n +
    BigInt((fractionValue ?? '').padEnd(9, '0') || '0');
  const durationMilliseconds = durationNanoseconds / 1_000_000n +
    (durationNanoseconds % 1_000_000n === 0n ? 0n : 1n);
  const timestamp = BigInt(Date.now()) - durationMilliseconds;
  if (timestamp < 0n) {
    throw new KafkaLakehouseError(
      'INVALID_ARGUMENT',
      'initialOffset by_duration resolves to a timestamp before the Unix epoch',
    );
  }
  return timestamp;
}

function timestampOffsetsByPartition(offsets: unknown): Map<number, bigint> {
  if (!Array.isArray(offsets)) {
    throw new KafkaLakehouseError(
      'INVALID_ARGUMENT',
      'fetchOffsetsAtTimestamp must return an array of partition offsets',
    );
  }
  const result = new Map<number, bigint>();
  for (const value of offsets) {
    if (typeof value !== 'object' || value === null) {
      throw new KafkaLakehouseError(
        'INVALID_ARGUMENT',
        'fetchOffsetsAtTimestamp returned an invalid partition offset',
      );
    }
    const entry = value as { readonly partition?: unknown; readonly offset?: unknown };
    if (typeof entry.partition !== 'number') {
      throw new KafkaLakehouseError('INVALID_ARGUMENT', 'Timestamp offsets require a valid partition');
    }
    offsetPartition(entry.partition);
    if (typeof entry.offset !== 'bigint' || entry.offset < -1n) {
      throw new KafkaLakehouseError(
        'INVALID_ARGUMENT',
        'Timestamp offsets must be non-negative integers or -1 when no record matches',
      );
    }
    if (result.has(entry.partition)) {
      throw new KafkaLakehouseError(
        'INVALID_ARGUMENT',
        `fetchOffsetsAtTimestamp returned partition ${entry.partition} more than once`,
      );
    }
    result.set(entry.partition, entry.offset);
  }
  return result;
}

export interface KafkaSinkConsumeOptions {
  readonly partitionsConsumedConcurrently?: number;
  readonly eachBatch: (payload: KafkaSinkBatchContext) => Promise<void>;
}

export const DEFAULT_MAX_BUFFERED_RECORDS = 5_000;

/** Internal consumer port shared by the Kafka client adapters. */
export interface KafkaSinkConsumerLike {
  readonly managed: boolean;
  readonly events?: KafkaSinkConsumerEvents;
  connect(): Promise<void>;
  subscribe(options: { readonly topic: string; readonly fromBeginning?: boolean }): Promise<void>;
  consume(options: KafkaSinkConsumeOptions): Promise<void>;
  commitOffsets(offsets: readonly KafkaGroupOffset[]): Promise<void>;
  seek(options: { readonly topic: string; readonly partition: number; readonly offset: string }): void;
  stop?(): Promise<void>;
  disconnect(): Promise<void>;
  on?: (event: string, listener: (event: unknown) => void | Promise<void>) => unknown;
  off?: (event: string, listener: (event: unknown) => void | Promise<void>) => unknown;
  removeListener?: (event: string, listener: (event: unknown) => void | Promise<void>) => unknown;
}

export interface KafkaSinkRunnerOptions {
  readonly initialOffset?: KafkaSinkInitialOffset;
  /** Explicit starting offsets for selected partitions on a new source. */
  readonly initialOffsets?: ReadonlyMap<number, KafkaOffset>;
  readonly fromBeginning?: boolean;
  readonly signal?: AbortSignal;
  readonly fetchOffsetBounds?: (topic: string) => Promise<readonly OffsetBounds[]>;
  readonly fetchOffsetsAtTimestamp?: (
    topic: string,
    timestamp: bigint,
  ) => Promise<readonly { readonly partition: number; readonly offset: bigint }[]>;
  readonly offsetBoundsCheckIntervalMs?: number;
  readonly sourceIdentityCheckIntervalMs?: number;
  /** Maximum wait for a partial batch, in milliseconds. Defaults to 1,000. */
  readonly maxBatchWaitMs?: number;
  readonly maxBufferedRecords?: number;
  readonly destinationRetry?: DestinationRetryOptions;
  readonly partitionsConsumedConcurrently?: number;
  readonly onProgress?: (result: FanoutResult) => void | Promise<void>;
  readonly onAssignment?: (starts: ReadonlyMap<number, bigint>) => void | Promise<void>;
  readonly onRetry?: (event: DestinationRetryEvent) => void | Promise<void>;
  readonly onError?: (error: unknown) => void | Promise<void>;
}

function registerConsumerListener(
  consumer: KafkaSinkConsumerLike,
  event: string,
  listener: (event: unknown) => void | Promise<void>,
): () => void {
  const registration = consumer.on?.(event, listener);
  if (typeof registration === 'function') {
    return registration as () => void;
  }
  if (consumer.off) {
    return () => { consumer.off?.(event, listener); };
  }
  if (consumer.removeListener) {
    return () => { consumer.removeListener?.(event, listener); };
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

function eventPayload(event: unknown): Record<string, unknown> | undefined {
  if (typeof event !== 'object' || event === null || !('payload' in event)) {
    return undefined;
  }
  const payload = event.payload;
  return typeof payload === 'object' && payload !== null
    ? payload as Record<string, unknown>
    : undefined;
}

function failurePayload(event: unknown): { readonly error?: unknown; readonly fatal?: unknown } | undefined {
  return eventPayload(event) as { readonly error?: unknown; readonly fatal?: unknown } | undefined;
}

function batchProcessedPayload(event: unknown): Record<string, unknown> | undefined {
  return eventPayload(event);
}

function recordsFromBatch(batch: KafkaSinkBatch): KafkaRecord[] {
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

function validateBatchOffsets(batch: KafkaSinkBatch): bigint {
  const first = offsetBigInt(batch.messages[0]!.offset);
  const fetched = batch.fetchedOffset === undefined ? first : offsetBigInt(batch.fetchedOffset);
  if (fetched > first) {
    throw new KafkaLakehouseError(
      'INVALID_ARGUMENT',
      `Kafka delivered offset ${first} before fetched offset ${fetched} for partition ${batch.partition}`,
    );
  }
  let previous = first;
  for (let index = 1; index < batch.messages.length; index += 1) {
    const offset = offsetBigInt(batch.messages[index]!.offset);
    if (offset <= previous) {
      throw new KafkaLakehouseError(
        'INVALID_ARGUMENT',
        `Kafka delivered offsets ${previous} and ${offset} out of order for partition ${batch.partition}`,
      );
    }
    previous = offset;
  }
  return fetched;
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
  // Managed clients can retry errors thrown back to their fetch loop.
  if (requiresCheckpointReview(error)) return true;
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
  const envelope = event as Record<string, unknown>;
  const payload = eventPayload(event) ?? envelope;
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

interface ResolvedKafkaSinkRunnerOptions {
  readonly initialOffset: KafkaSinkInitialOffset;
  readonly initialTimestamp: bigint | undefined;
  readonly maxBatchWaitMs: number;
  readonly maxBufferedRecords: number;
  readonly offsetBoundsCheckIntervalMs: number;
  readonly sourceIdentityCheckIntervalMs: number;
  readonly partitionsConsumedConcurrently: number;
  readonly destinationRetry: ResolvedDestinationRetryOptions;
}

function resolveRunnerOptions(options: KafkaSinkRunnerOptions): ResolvedKafkaSinkRunnerOptions {
  const initialOffset = options.initialOffset ??
    (options.fromBeginning === false ? 'latest' : 'earliest');
  const maxBatchWaitMs = options.maxBatchWaitMs ?? 1_000;
  const maxBufferedRecords = options.maxBufferedRecords ?? DEFAULT_MAX_BUFFERED_RECORDS;
  const offsetBoundsCheckIntervalMs = options.offsetBoundsCheckIntervalMs ?? 30_000;
  const sourceIdentityCheckIntervalMs = options.sourceIdentityCheckIntervalMs ?? 0;
  const partitionsConsumedConcurrently = options.partitionsConsumedConcurrently ?? 4;
  let initialTimestamp: bigint | undefined;

  if (initialOffset !== 'earliest' && initialOffset !== 'latest') {
    if (typeof initialOffset !== 'string' || !initialOffset.startsWith('by_duration:')) {
      throw new KafkaLakehouseError('INVALID_ARGUMENT', 'initialOffset must be earliest, latest, or by_duration');
    }
    initialTimestamp = initialOffsetTimestamp(initialOffset);
    if (!options.fetchOffsetsAtTimestamp) {
      throw new KafkaLakehouseError(
        'INVALID_ARGUMENT',
        'initialOffset by_duration requires fetchOffsetsAtTimestamp',
      );
    }
  }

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
    initialTimestamp,
    maxBatchWaitMs,
    maxBufferedRecords,
    offsetBoundsCheckIntervalMs,
    sourceIdentityCheckIntervalMs,
    partitionsConsumedConcurrently,
    destinationRetry: resolveDestinationRetry(options.destinationRetry),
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

/** Runs the sink policy against a client-neutral consumer port. */
export async function runKafkaSink(
  consumer: KafkaSinkConsumerLike,
  sink: KafkaLakehouseSink,
  options: KafkaSinkRunnerOptions = {},
  resolvedSource?: ResolvedKafkaSource,
): Promise<void> {
  const managedConsumer = consumer.managed;
  if (managedConsumer && !options.signal) {
    throw new KafkaLakehouseError(
      'INVALID_ARGUMENT',
      'Managed Kafka consumers require an AbortSignal to control their lifetime',
    );
  }
  if (options.signal?.aborted) {
    return;
  }
  const {
    initialOffset,
    initialTimestamp,
    maxBatchWaitMs,
    maxBufferedRecords,
    offsetBoundsCheckIntervalMs,
    sourceIdentityCheckIntervalMs,
    partitionsConsumedConcurrently,
    destinationRetry,
  } = resolveRunnerOptions(options);
  let source: ResolvedKafkaSource = resolvedSource ?? await sink.resolveSource();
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
  let sourceGeneration = 0;
  try {
    await consumer.connect();
    await consumer.subscribe({
      topic: source.topic,
      fromBeginning: initialOffset === 'earliest',
    });
    const initialCheckpoints = await sink.checkpoints(source);
    const currentCheckpoints = new Map(initialCheckpoints);
    let currentBounds: ReadonlyMap<number, OffsetBounds> | undefined;
    const initialTimestampOffsets = new Map<number, bigint>();
    let boundsRefreshedAt = 0;
    let pendingBoundsRequest: {
      readonly promise: Promise<ReadonlyMap<number, OffsetBounds>>;
      readonly checkpoints: ReadonlyMap<string, SinkCheckpoint>;
    } | undefined;
    const resolveTimestampOffsets = (
      assignedPartitions: readonly number[],
      bounds: ReadonlyMap<number, OffsetBounds> | undefined,
    ): void => {
      if (!initialOffset.startsWith('by_duration:')) {
        return;
      }
      for (const partition of assignedPartitions) {
        const timestampOffset = initialTimestampOffsets.get(partition);
        if (timestampOffset === undefined || timestampOffset >= 0n) {
          continue;
        }
        const endOffset = bounds?.get(partition)?.high;
        if (endOffset === undefined) {
          throw new KafkaLakehouseError(
            'INVALID_ARGUMENT',
            `Offset bounds are required to start partition ${partition} after its timestamp lookback`,
          );
        }
        initialTimestampOffsets.set(partition, endOffset);
      }
    };
    const getBounds = async (
      force: boolean,
      assignedPartitions: readonly number[],
    ): Promise<ReadonlyMap<number, OffsetBounds> | undefined> => {
      const lookupSource = source;
      if (initialOffset.startsWith('by_duration:')) {
        const missingOffsets = assignedPartitions.filter((partition) =>
          !initialTimestampOffsets.has(partition) &&
          options.initialOffsets?.has(partition) !== true &&
          needsInitialPosition(currentCheckpoints, partition));
        if (missingOffsets.length > 0) {
          const response = await options.fetchOffsetsAtTimestamp!(source.topic, initialTimestamp!);
          if (!sameSourceIdentity(source, lookupSource)) return undefined;
          const offsets = timestampOffsetsByPartition(response);
          for (const partition of missingOffsets) {
            const offset = offsets.get(partition);
            if (offset === undefined) {
              throw new KafkaLakehouseError(
                'INVALID_ARGUMENT',
                `Timestamp lookup omitted partition ${partition}`,
              );
            }
            initialTimestampOffsets.set(partition, offset);
          }
        }
      }
      if (!options.fetchOffsetBounds) {
        resolveTimestampOffsets(assignedPartitions, undefined);
        return undefined;
      }
      const fresh = currentBounds !== undefined &&
        Date.now() - boundsRefreshedAt < offsetBoundsCheckIntervalMs;
      if (!force && fresh) {
        resolveTimestampOffsets(assignedPartitions, currentBounds);
        validateBounds(
          currentCheckpoints,
          currentBounds!,
          initialOffset,
          options.initialOffsets,
          false,
          assignedPartitions,
          true,
          initialTimestampOffsets,
        );
        return currentBounds;
      }
      const request = pendingBoundsRequest ??= {
        promise: Promise.resolve(options.fetchOffsetBounds(source.topic)).then(indexBounds),
        checkpoints: new Map(currentCheckpoints),
      };
      try {
        const bounds = await request.promise;
        if (!sameSourceIdentity(source, lookupSource)) return undefined;
        if (pendingBoundsRequest === request) {
          currentBounds = bounds;
          boundsRefreshedAt = Date.now();
          pendingBoundsRequest = undefined;
        }
        resolveTimestampOffsets(assignedPartitions, bounds);
        // Low watermarks only move forward, so compare them with current sink
        // progress. High watermarks may be stale while the request is in flight.
        validateBounds(
          currentCheckpoints,
          bounds,
          initialOffset,
          options.initialOffsets,
          false,
          assignedPartitions,
          true,
          initialTimestampOffsets,
        );
        validateBounds(
          request.checkpoints,
          bounds,
          initialOffset,
          options.initialOffsets,
          true,
          assignedPartitions,
          false,
          initialTimestampOffsets,
        );
        return bounds;
      } catch (error) {
        if (pendingBoundsRequest === request) {
          pendingBoundsRequest = undefined;
        }
        throw error;
      }
    };
    const assignPartitions = async (
      partitions: Iterable<number>,
      checkpoints: ReadonlyMap<string, SinkCheckpoint>,
      bounds: ReadonlyMap<number, OffsetBounds> | undefined,
      generation: number,
    ): Promise<void> => {
      for (const partition of partitions) {
        const safeStart = startOffset(
          checkpoints,
          partition,
          initialOffset,
          bounds,
          options.initialOffsets?.get(partition),
          initialTimestampOffsets,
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
    };
    batchBuffer = createBatchBuffer({
      sink,
      source: () => source,
      maxWaitMs: maxBatchWaitMs,
      maxRecords: maxBufferedRecords,
      destinationRetry,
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
      onRetry: options.onRetry
        ? async (event) => {
          try {
            await options.onRetry!(event);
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
        if (generation !== assignmentGeneration) {
          return true;
        }
        if (sameSourceIdentity(source, latest)) {
          source = latest;
          sourceIdentityCheckedAt = Date.now();
          return false;
        }
        // A retry callback can itself be waiting for this refresh to finish.
        // Fence the old work immediately and let the buffer serialize writes.
        sourceGeneration += 1;
        offsetCommitter.revoke();
        void batchBuffer!.flush();
        const checkpoints = await sink.checkpoints(latest);
        if (generation !== assignmentGeneration) {
          return true;
        }
        source = latest;
        sourceIdentityCheckedAt = Date.now();
        replaceCheckpoints(currentCheckpoints, checkpoints);
        // The timestamp cutoff is fixed for this run, but offsets belong to
        // one topic identity, including a no-match fallback to the log end.
        initialTimestampOffsets.clear();
        pendingBoundsRequest = undefined;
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
        await assignPartitions(assigned, currentCheckpoints, bounds, generation);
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
    const eventConsumer = consumer;
    const canListen = typeof eventConsumer.on === 'function';
    const partitionsAssignedEvent = eventConsumer.events?.partitionsAssigned;
    if (partitionsAssignedEvent && canListen) {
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
          await assignPartitions(assignedPartitions, checkpoints, bounds, generation);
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
        partitionsAssignedEvent,
        onGroupJoin,
      );
      const rebalancingEvent = eventConsumer.events?.rebalancing;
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
    const endBatchProcessEvent = eventConsumer.events?.batchProcessed;
    if (endBatchProcessEvent && canListen) {
      const onEndBatchProcess = (event: unknown) => {
        const payload = batchProcessedPayload(event);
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
    const crashEvent = eventConsumer.events?.failure;
    if (managedConsumer && crashEvent && canListen) {
      const onCrash = (event: unknown) => {
        const payload = failurePayload(event);
        if (payload?.fatal === true) {
          resolveFatalCrash?.(payload.error ?? new Error(
            'Kafka consumer stopped after a non-retriable failure',
          ));
        }
      };
      removeCrashListener = registerConsumerListener(consumer, crashEvent, onCrash);
    }
    if (options.signal?.aborted) {
      return;
    }
    const runPromise = consumer.consume({
      partitionsConsumedConcurrently,
      eachBatch: async (payload) => {
        try {
          const { batch, isRunning, isStale } = payload;
          const generation = assignmentGeneration;
          await assignmentPromise;
          if (generation !== assignmentGeneration) {
            return;
          }
          if (assignmentError !== undefined) {
            throw assignmentError;
          }
          if (generation !== 0 && partitionProgress.assignmentStart(batch.partition) === undefined) {
            return;
          }
          const topicGeneration = sourceGeneration;
          const isAssigned = () => generation === assignmentGeneration && topicGeneration === sourceGeneration;
          const isBatchCurrent = () => isAssigned() && isRunning() && !isStale();
          if (!isRunning() || isStale() || batch.messages.length === 0) {
            return;
          }
          if (await refreshSourceIdentity(false, batch.partition)) {
            return;
          }
          if (!isBatchCurrent()) {
            return;
          }
          if (batch.topic !== source.topic) {
            throw new KafkaLakehouseError(
              'INVALID_ARGUMENT',
              `Kafka delivered ${batch.topic}; this sink subscribes to ${source.topic}`,
            );
          }
          const fetchedOffset = validateBatchOffsets(batch);
          const bounds = await getBounds(false, [batch.partition]);
          if (!isBatchCurrent()) {
            return;
          }
          const assignedStart = partitionProgress.assignmentStart(batch.partition) ??
            startOffset(
              currentCheckpoints,
              batch.partition,
              initialOffset,
              bounds,
              options.initialOffsets?.get(batch.partition),
              initialTimestampOffsets,
            );
          const safeStart = minimumCheckpoint(currentCheckpoints, batch.partition, assignedStart);
          const seekToSafeStart = (): boolean => {
            if (partitionProgress.hasSought(batch.partition, safeStart)) {
              return false;
            }
            partitionProgress.markSought(batch.partition, safeStart);
            consumer.seek({
              topic: batch.topic,
              partition: batch.partition,
              offset: safeStart.toString(),
            });
            return true;
          };
          // A sink without a checkpoint cannot deduplicate pre-start records.
          if (fetchedOffset < safeStart && needsInitialPosition(currentCheckpoints, batch.partition)) {
            if (seekToSafeStart()) {
              return;
            }
            throw new KafkaLakehouseError(
              'BROKER_OFFSET_BEHIND',
              `Kafka still fetches partition ${batch.partition} from ${fetchedOffset} ` +
                `after seeking to its initial offset ${safeStart}`,
            );
          }
          const filteredNext = partitionProgress.filteredNext(batch.partition, safeStart)!;
          if (fetchedOffset > safeStart && fetchedOffset > filteredNext) {
            if (seekToSafeStart()) {
              return;
            }
            throw new KafkaLakehouseError(
              'BROKER_OFFSET_AHEAD',
              `Kafka still fetches partition ${batch.partition} from ${fetchedOffset} ` +
                `after seeking to durable sink offset ${safeStart}; no offsets were committed`,
            );
          }
          await payload.heartbeat();
          if (!isBatchCurrent()) {
            return;
          }
          await batchBuffer!.enqueue({ payload, records: recordsFromBatch(batch), isAssigned });
          if (isBatchCurrent()) {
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
    batchBuffer?.close(options.signal?.reason ?? new Error('Kafka lakehouse sink runner stopped'));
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
