import { offsetBigInt } from './checkpoint.js';

export interface KafkaGroupOffset {
  readonly topic: string;
  readonly partition: number;
  readonly offset: string;
}

interface KafkaOffsetCommitterConsumer {
  commitOffsets(offsets: readonly KafkaGroupOffset[]): Promise<void>;
}

interface PendingOffset extends KafkaGroupOffset {
  readonly nextOffset: bigint;
}

const retryDelayStartMs = 250;
const retryDelayLimitMs = 5_000;

function offsetKey(topic: string, partition: number): string {
  return `${topic}\u0000${partition}`;
}

/** Commits only durable offsets, serializes requests, and retries per assignment. */
export function createKafkaOffsetCommitter(
  consumer: KafkaOffsetCommitterConsumer,
  reportError: (error: unknown) => Promise<void>,
): {
  assign(topic: string, starts: ReadonlyMap<number, bigint>): Promise<void>;
  revoke(): void;
  commit(offsets: readonly KafkaGroupOffset[]): Promise<void>;
  close(): Promise<void>;
} {
  let assignmentGeneration = 0;
  let assignmentKnown = false;
  let assignment: { topic: string; partitions: ReadonlySet<number> } | undefined;
  const pending = new Map<string, PendingOffset>();
  let retryTimer: ReturnType<typeof setTimeout> | undefined;
  let retryDelayMs = retryDelayStartMs;
  let inFlight: Promise<void> | undefined;
  let inFlightGeneration: number | undefined;
  let closed = false;

  const cancelRetry = () => {
    if (retryTimer !== undefined) {
      clearTimeout(retryTimer);
      retryTimer = undefined;
    }
  };

  const retry = (generation: number) => {
    if (
      closed || generation !== assignmentGeneration || retryTimer !== undefined ||
      pending.size === 0
    ) {
      return;
    }
    const delayMs = retryDelayMs;
    retryDelayMs = Math.min(retryDelayMs * 2, retryDelayLimitMs);
    retryTimer = setTimeout(() => {
      retryTimer = undefined;
      if (!closed && generation === assignmentGeneration) {
        void drain().catch(() => {});
      }
    }, delayMs);
  };

  const drain = async (): Promise<void> => {
    if (closed || retryTimer !== undefined || pending.size === 0) {
      return;
    }
    if (inFlight) {
      const previousGeneration = inFlightGeneration;
      let previousError: unknown;
      let previousFailed = false;
      try {
        await inFlight;
      } catch (error) {
        // A newer offset or assignment can still be waiting behind this commit.
        previousFailed = true;
        previousError = error;
      }
      if (closed) {
        return;
      }
      if (previousGeneration === assignmentGeneration && previousFailed) {
        throw previousError;
      }
      if (pending.size > 0 && retryTimer === undefined) {
        return drain();
      }
      return;
    }

    const generation = assignmentGeneration;
    const committing = [...pending.values()]
      .sort((left, right) => left.topic.localeCompare(right.topic) ||
        left.partition - right.partition)
      .map(({ topic, partition, offset }) => ({ topic, partition, offset }));
    const attempt = Promise.resolve()
      .then(() => consumer.commitOffsets(committing))
      .then(() => {
        if (closed || generation !== assignmentGeneration) {
          return;
        }
        for (const { topic, partition, offset } of committing) {
          const key = offsetKey(topic, partition);
          const queued = pending.get(key);
          if (queued && queued.nextOffset <= offsetBigInt(offset)) {
            pending.delete(key);
          }
        }
        retryDelayMs = retryDelayStartMs;
      })
      .catch(async (error: unknown) => {
        if (!closed && generation === assignmentGeneration) {
          await reportError(error);
          retry(generation);
        }
        throw error;
      })
      .finally(() => {
        inFlight = undefined;
        inFlightGeneration = undefined;
        if (!closed && pending.size > 0 && retryTimer === undefined) {
          void drain().catch(() => {});
        }
      });
    inFlight = attempt;
    inFlightGeneration = generation;
    return attempt;
  };

  const clearAssignment = () => {
    assignmentGeneration += 1;
    assignmentKnown = true;
    assignment = undefined;
    pending.clear();
    retryDelayMs = retryDelayStartMs;
    cancelRetry();
  };

  return {
    async assign(topic, starts) {
      if (closed) {
        return;
      }
      clearAssignment();
      assignment = { topic, partitions: new Set(starts.keys()) };
      for (const [partition, nextOffset] of starts) {
        pending.set(offsetKey(topic, partition), {
          topic,
          partition,
          offset: nextOffset.toString(),
          nextOffset,
        });
      }
      await drain();
    },

    revoke() {
      if (!closed) {
        clearAssignment();
      }
    },

    async commit(offsets) {
      if (closed) {
        return;
      }
      let advanced = false;
      for (const { topic, partition, offset } of offsets) {
        if (
          assignmentKnown &&
          (!assignment || assignment.topic !== topic ||
            !assignment.partitions.has(partition))
        ) {
          continue;
        }
        const nextOffset = offsetBigInt(offset);
        const key = offsetKey(topic, partition);
        const current = pending.get(key);
        if (!current || nextOffset > current.nextOffset) {
          pending.set(key, { topic, partition, offset, nextOffset });
          advanced = true;
        }
      }
      if (advanced && retryTimer !== undefined) {
        cancelRetry();
      }
      await drain();
    },

    async close() {
      if (closed) {
        return;
      }
      closed = true;
      clearAssignment();
      if (inFlight) {
        try {
          await inFlight;
        } catch {
          // Closing must not replace the consumer's primary failure.
        }
      }
    },
  };
}
