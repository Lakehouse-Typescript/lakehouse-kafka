import { KafkaLakehouseError } from './errors.js';
import { setTimeout as delay } from 'node:timers/promises';
import type {
  DestinationRetryEvent,
  ResolvedDestinationRetryOptions,
} from './destination-retry.js';
import { offsetBigInt } from './offset-utils.js';
import { SinkFanoutError, type KafkaLakehouseSink, type FanoutResult } from './coordinator.js';
import { updateCheckpoints } from './kafka-offsets.js';
import type { KafkaSinkBatchContext } from './kafka-sink-runner.js';
import type { KafkaRecord, ResolvedKafkaSource, SinkCheckpoint } from './types.js';

export interface BufferedBatch {
  readonly payload: KafkaSinkBatchContext;
  readonly records: readonly KafkaRecord[];
}

interface PendingBatch extends BufferedBatch {
  readonly resolve: () => void;
  readonly reject: (error: unknown) => void;
  heartbeatFailed: boolean;
  heartbeatFailure: unknown;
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
      if (entry.heartbeatFailed || !payload.isRunning() || payload.isStale()) {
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

  const flushEntries = async (entries: readonly PendingBatch[]) => {
    const ready = entries.filter(({ payload }) => payload.isRunning() && !payload.isStale());
    if (ready.length === 0) {
      for (const entry of entries) entry.resolve();
      return;
    }
    const failedHeartbeat = ready.find(({ heartbeatFailed }) => heartbeatFailed);
    if (failedHeartbeat) {
      for (const entry of ready) entry.reject(failedHeartbeat.heartbeatFailure);
      for (const entry of entries) {
        if (!ready.includes(entry)) entry.resolve();
      }
      return;
    }
    try {
      const records = ready.flatMap(({ records: values }) => values);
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
          if (closedError !== undefined) {throw closedError;}
          try {
            result = await sink.processBatch(records, { source: batchSource, checkpoints });
            break;
          } catch (error) {
            if (error instanceof SinkFanoutError) {
              updateCheckpoints(checkpoints, error.statuses);
            }
            const currentEntries = ready.filter(({ payload }) =>
              payload.isRunning() && !payload.isStale());
            const failedHeartbeat = currentEntries.find(({ heartbeatFailed }) => heartbeatFailed);
            if (closedError !== undefined || currentEntries.length === 0 || failedHeartbeat ||
              !destinationRetry.shouldRetry(error) ||
              destinationRetry.maxRetries !== undefined && retries >= destinationRetry.maxRetries) {
              if (failedHeartbeat) {throw failedHeartbeat.heartbeatFailure;}
              throw error;
            }
            retries += 1;
            await onRetry?.({ error, retry: retries, delayMs: backoffMs });
            const retryAt = Date.now() + backoffMs;
            while (Date.now() < retryAt) {
              if (closedError !== undefined) {throw closedError;}
              const stillCurrent = ready.some(({ payload }) =>
                payload.isRunning() && !payload.isStale());
              if (!stillCurrent) {throw error;}
              const heartbeatError = ready.find(({ payload, heartbeatFailed }) =>
                payload.isRunning() && !payload.isStale() && heartbeatFailed);
              if (heartbeatError) {throw heartbeatError.heartbeatFailure;}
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
      const failedHeartbeat = ready.find(({ heartbeatFailed }) => heartbeatFailed);
      if (failedHeartbeat) {
        throw failedHeartbeat.heartbeatFailure;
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
        payload.resolveThrough(finalMessage.offset);
        const previous = commits.get(batch.partition);
        if (previous === undefined || safeOffset > BigInt(previous)) {
          commits.set(batch.partition, safeOffset.toString());
        }
      }

      if (commits.size > 0) {
        await Promise.all(ready.map(({ payload }) => payload.heartbeat()));
        await commitOffsets([...commits].map(([partition, offset]) => ({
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
