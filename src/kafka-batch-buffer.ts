import { KafkaLakehouseError } from './errors.js';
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
}

interface BatchBufferOptions {
  readonly sink: KafkaLakehouseSink;
  readonly source: () => ResolvedKafkaSource;
  readonly maxWaitMs: number;
  readonly maxRecords: number;
  readonly onProgress?: ((result: FanoutResult) => void | Promise<void>) | undefined;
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
  onProgress,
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
