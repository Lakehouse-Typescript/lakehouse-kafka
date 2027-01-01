import { KafkaLakehouseError } from './errors.js';
import { setTimeout as delay } from 'node:timers/promises';
import type {
  DestinationRetryEvent,
  ResolvedDestinationRetryOptions,
} from './destination-retry.js';
import { offsetBigInt } from './offset-utils.js';
import { SinkFanoutError, type KafkaLakehouseSink, type FanoutResult } from './coordinator.js';
import { minimumCheckpoint, updateCheckpoints } from './kafka-offsets.js';
import type { KafkaSinkBatchContext } from './kafka-sink-runner.js';
import type { KafkaRecord, ResolvedKafkaSource, SinkCheckpoint } from './types.js';

export interface BufferedBatch {
  readonly payload: KafkaSinkBatchContext;
  readonly records: readonly KafkaRecord[];
  readonly isAssigned?: () => boolean;
}

interface PendingBatch extends BufferedBatch {
  readonly resolve: () => void;
  readonly reject: (error: unknown) => void;
  heartbeatFailed: boolean;
  heartbeatFailure: unknown;
}

function isAssigned(entry: BufferedBatch): boolean {
  return entry.isAssigned?.() ?? true;
}

function isCurrent(entry: BufferedBatch): boolean {
  return isAssigned(entry) && entry.payload.isRunning() && !entry.payload.isStale();
}

interface BatchBufferOptions {
  readonly sink: KafkaLakehouseSink;
  readonly source: () => ResolvedKafkaSource;
  readonly maxWaitMs: number;
  readonly maxRecords: number;
  readonly destinationRetry: ResolvedDestinationRetryOptions;
  readonly onProgress?: ((result: FanoutResult) => void | Promise<void>) | undefined;
  readonly onRetry?: ((event: DestinationRetryEvent) => void | Promise<void>) | undefined;
  readonly checkpoints: Map<string, SinkCheckpoint>;
  readonly commitOffsets: (offsets: readonly {
    readonly topic: string;
    readonly partition: number;
    readonly offset: string;
  }[]) => Promise<void>;
}

export function createBatchBuffer({
  sink,
  source,
  maxWaitMs,
  maxRecords,
  destinationRetry,
  onProgress,
  onRetry,
  checkpoints,
  commitOffsets,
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
  let pendingHeartbeatTimer: ReturnType<typeof setInterval> | undefined;
  let pendingHeartbeatInFlight: Promise<void> | undefined;

  const heartbeatEntries = async (entries: readonly PendingBatch[]) => {
    await Promise.all(entries.map(async (entry) => {
      const { payload } = entry;
      if (entry.heartbeatFailed || !isCurrent(entry)) {
        return;
      }
      try {
        await payload.heartbeat();
      } catch (error) {
        entry.heartbeatFailed = true;
        entry.heartbeatFailure = error;
      }
    }));
  };

  const startPendingHeartbeat = () => {
    if (pendingHeartbeatTimer !== undefined || pending.length === 0) {
      return;
    }
    pendingHeartbeatTimer = setInterval(() => {
      if (pendingHeartbeatInFlight !== undefined) {
        return;
      }
      pendingHeartbeatInFlight = heartbeatEntries(pending)
        .finally(() => {
          pendingHeartbeatInFlight = undefined;
        });
    }, 1_000);
  };

  const stopPendingHeartbeat = async () => {
    if (pendingHeartbeatTimer !== undefined) {
      clearInterval(pendingHeartbeatTimer);
      pendingHeartbeatTimer = undefined;
    }
    if (pendingHeartbeatInFlight) {
      await pendingHeartbeatInFlight;
    }
  };

  const schedule = () => {
    if (maxWaitMs === 0 || pending.length === 0) {
      return;
    }
    startPendingHeartbeat();
    if (timer !== undefined) {
      return;
    }
    timer = setTimeout(() => {
      timer = undefined;
      void flush();
    }, maxWaitMs);
  };

  const writeEntries = async (entries: readonly PendingBatch[]) => {
    let ready = entries;
    const retainCurrent = () => {
      if (closedError !== undefined) {throw closedError;}
      ready = ready.filter(isCurrent);
      const failed = ready.find(({ heartbeatFailed }) => heartbeatFailed);
      if (failed) {throw failed.heartbeatFailure;}
      return ready.length > 0;
    };
    const batchSource = source();
    let result: FanoutResult;
    let heartbeatInFlight: Promise<void> | undefined;
    const heartbeatTimer = setInterval(() => {
      if (heartbeatInFlight !== undefined) {
        return;
      }
      heartbeatInFlight = heartbeatEntries(ready)
        .finally(() => {
          heartbeatInFlight = undefined;
        });
    }, 1_000);
    let retries = 0;
    let backoffMs = destinationRetry.initialBackoffMs;
    try {
      while (true) {
        if (!retainCurrent()) return;
        const records = ready.flatMap((entry) => entry.records);
        try {
          // A Kafka fetch covers compacted offsets and aborted transactions along the way.
          const readFrom = new Map<number, bigint>();
          for (const { partition } of records) {
            if (!readFrom.has(partition)) { readFrom.set(partition, minimumCheckpoint(checkpoints, partition)); }
          }
          result = await sink.processBatch(records, { source: batchSource, checkpoints, readFrom });
          break;
        } catch (error) {
          if (error instanceof SinkFanoutError && ready.some(isAssigned)) {
            updateCheckpoints(checkpoints, error.statuses);
          }
          if (!destinationRetry.shouldRetry(error)) throw error;
          if (!retainCurrent()) return;
          if (destinationRetry.maxRetries !== undefined && retries >= destinationRetry.maxRetries) {
            throw error;
          }
          retries += 1;
          await onRetry?.({ error, retry: retries, delayMs: backoffMs });
          const retryAt = Date.now() + backoffMs;
          while (Date.now() < retryAt) {
            if (!retainCurrent()) return;
            await delay(Math.min(1_000, retryAt - Date.now()));
          }
          backoffMs = Math.min(backoffMs * 2, destinationRetry.maxBackoffMs);
        }
      }
    } finally {
      clearInterval(heartbeatTimer);
      if (heartbeatInFlight !== undefined) {
        await heartbeatInFlight;
      }
    }
    // A late write belongs to the generation that started it. A new assignment
    // has already loaded its own checkpoints, even if it owns the same partitions.
    if (!ready.some(isAssigned)) return;
    updateCheckpoints(checkpoints, result.statuses);
    if (!retainCurrent()) return;
    await onProgress?.(result);

    if (!retainCurrent()) return;
    await heartbeatEntries(ready);
    if (!retainCurrent()) return;

    for (const { payload } of ready) {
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
    }

    const commits = new Map<number, string>();
    for (const { payload } of ready) {
      const { partition, messages } = payload.batch;
      payload.resolveThrough(messages.at(-1)!.offset);
      commits.set(partition, result.safeOffsets.get(partition)!.toString());
    }
    await commitOffsets([...commits].map(([partition, offset]) => ({
      topic: batchSource.topic,
      partition,
      offset,
    })));
  };

  const flushEntries = async (entries: readonly PendingBatch[]) => {
    const ready: PendingBatch[] = [];
    for (const entry of entries) {
      if (isCurrent(entry)) ready.push(entry);
      else entry.resolve();
    }
    try {
      if (ready.length === 0) return;
      await writeEntries(ready);
      for (const entry of ready) entry.resolve();
    } catch (error) {
      for (const entry of ready) entry.reject(error);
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
    const heartbeatStopped = stopPendingHeartbeat();
    const entries = pending.splice(0);
    pendingRecords = 0;
    activeFlush = heartbeatStopped.then(() => flushEntries(entries)).finally(() => {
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
        pending.push({ ...batch, resolve, reject, heartbeatFailed: false, heartbeatFailure: undefined });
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
      if (closedError !== undefined) {return;}
      closedError = error;
      if (timer !== undefined) {
        clearTimeout(timer);
        timer = undefined;
      }
      if (pendingHeartbeatTimer !== undefined) {
        clearInterval(pendingHeartbeatTimer);
        pendingHeartbeatTimer = undefined;
      }
      for (const entry of pending.splice(0)) {
        entry.reject(error);
      }
      pendingRecords = 0;
    },
  };
}
