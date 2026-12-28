import { KafkaLakehouseError } from './errors.js';
import { lowestNextOffset, offsetBigInt } from './offset-utils.js';
import type { KafkaSinkInitialOffset } from './kafka-sink-runner.js';
import type {
  KafkaOffset,
  OffsetBounds,
  ResolvedKafkaSource,
  SinkCheckpoint,
} from './types.js';

export function minimumCheckpoint(
  checkpoints: ReadonlyMap<string, SinkCheckpoint>,
  partition: number,
  initialOffset = 0n,
): bigint {
  return lowestNextOffset(checkpoints.values(), partition, initialOffset);
}

export function sameSourceIdentity(
  left: ResolvedKafkaSource,
  right: ResolvedKafkaSource,
): boolean {
  return left.sourceId === right.sourceId && left.topicIdentity === right.topicIdentity;
}

export function needsInitialPosition(
  checkpoints: ReadonlyMap<string, SinkCheckpoint>,
  partition: number,
): boolean {
  return checkpoints.size === 0 ||
    [...checkpoints.values()].some(({ nextOffsets }) => !nextOffsets.has(partition));
}

export function indexBounds(bounds: readonly OffsetBounds[]): ReadonlyMap<number, OffsetBounds> {
  const indexed = new Map<number, OffsetBounds>();
  for (const bound of bounds) {
    const partition = bound.partition;
    if (indexed.has(partition)) {
      throw new KafkaLakehouseError(
        'INVALID_ARGUMENT',
        `fetchOffsetBounds returned partition ${partition} more than once`,
      );
    }
    indexed.set(partition, bound);
  }
  return indexed;
}

export function startOffset(
  checkpoints: ReadonlyMap<string, SinkCheckpoint>,
  partition: number,
  initialOffset: KafkaSinkInitialOffset,
  bounds: ReadonlyMap<number, OffsetBounds> | undefined,
  explicitOffset?: KafkaOffset,
  timestampOffsets?: ReadonlyMap<number, bigint>,
): bigint {
  const partitionBounds = bounds?.get(partition);
  let fallback = explicitOffset === undefined ? undefined : offsetBigInt(explicitOffset);
  if (fallback === undefined && initialOffset === 'latest') {
    if (!partitionBounds && needsInitialPosition(checkpoints, partition)) {
      throw new KafkaLakehouseError(
        'INVALID_ARGUMENT',
        `Offset bounds are required to start new partition ${partition} at the latest offset`,
      );
    }
    fallback = partitionBounds?.high ?? 0n;
  }
  if (fallback === undefined && initialOffset.startsWith('by_duration:') &&
    needsInitialPosition(checkpoints, partition)) {
    const timestampOffset = timestampOffsets?.get(partition);
    if (timestampOffset === undefined) {
      throw new KafkaLakehouseError(
        'INVALID_ARGUMENT',
        `No timestamp offset was resolved for partition ${partition}`,
      );
    }
    if (timestampOffset < 0n) {
      if (partitionBounds === undefined) {
        throw new KafkaLakehouseError(
          'INVALID_ARGUMENT',
          `Offset bounds are required to start partition ${partition} after its timestamp lookback`,
        );
      }
      fallback = partitionBounds.high;
    } else {
      fallback = timestampOffset;
    }
  }
  if (fallback === undefined) {
    fallback = partitionBounds?.low ?? 0n;
  }
  return minimumCheckpoint(checkpoints, partition, fallback);
}

export function validateBounds(
  checkpoints: ReadonlyMap<string, SinkCheckpoint>,
  bounds: ReadonlyMap<number, OffsetBounds>,
  initialOffset: KafkaSinkInitialOffset,
  initialOffsets?: ReadonlyMap<number, KafkaOffset>,
  checkHighWatermark = true,
  partitions: Iterable<number> = bounds.keys(),
  checkLowWatermark = true,
  timestampOffsets?: ReadonlyMap<number, bigint>,
): void {
  for (const partition of partitions) {
    const bound = bounds.get(partition);
    if (!bound) {
      continue;
    }
    const committed = startOffset(
      checkpoints,
      partition,
      initialOffset,
      bounds,
      initialOffsets?.get(partition),
      timestampOffsets,
    );
    if (checkLowWatermark && committed < bound.low) {
      throw new KafkaLakehouseError(
        'OFFSET_RETENTION_GAP',
        `Partition ${partition} retains offsets from ${bound.low}, ` +
          `but the lowest sink checkpoint is ${committed}`,
      );
    }
    if (checkHighWatermark) {
      // The minimum controls replay. A different destination may already
      // contain offsets from a broker history that has since been truncated.
      const explicit = initialOffsets?.get(partition);
      let highest = committed;
      for (const checkpoint of checkpoints.values()) {
        const next = checkpoint.nextOffsets.get(partition) ??
          (explicit === undefined ? undefined : offsetBigInt(explicit));
        if (next !== undefined && next > highest) {
          highest = next;
        }
        const pickedEnd = checkpoint.pickedOffsets?.get(partition)?.at(-1)?.nextOffset;
        if (pickedEnd !== undefined && pickedEnd > highest) {
          highest = pickedEnd;
        }
      }
      if (highest > bound.high) {
        throw new KafkaLakehouseError(
          'OFFSET_REGRESSION',
          `Partition ${partition} ends at ${bound.high}, ` +
            `but a sink start position is ${highest}`,
        );
      }
    }
  }
}

export function updateCheckpoints(
  current: Map<string, SinkCheckpoint>,
  statuses: ReadonlyMap<string, { readonly checkpoint?: SinkCheckpoint }>,
): void {
  for (const [sink, status] of statuses) {
    if (status.checkpoint) {
      current.set(sink, status.checkpoint);
    }
  }
}

export function replaceCheckpoints(
  target: Map<string, SinkCheckpoint>,
  source: ReadonlyMap<string, SinkCheckpoint>,
): void {
  target.clear();
  for (const [sink, checkpoint] of source) {
    target.set(sink, checkpoint);
  }
}
