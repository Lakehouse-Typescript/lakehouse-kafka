import { KafkaLakehouseError } from './errors.js';
import { offsetBigInt } from './offset-utils.js';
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
  let minimum: bigint | undefined;
  for (const checkpoint of checkpoints.values()) {
    const next = checkpoint.nextOffsets.get(partition) ?? initialOffset;
    if (minimum === undefined || next < minimum) {
      minimum = next;
    }
  }
  return minimum ?? initialOffset;
}

export function sourceIdentityKey(source: ResolvedKafkaSource): string {
  return `${source.sourceId}\u0000${source.topicIdentity}`;
}

export function hasPartitionCheckpoint(
  checkpoints: ReadonlyMap<string, SinkCheckpoint>,
  partition: number,
): boolean {
  return [...checkpoints.values()].some(({ nextOffsets }) => nextOffsets.has(partition));
}

export function startOffset(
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

export function validateBounds(
  checkpoints: ReadonlyMap<string, SinkCheckpoint>,
  bounds: readonly OffsetBounds[],
  initialOffset: 'earliest' | 'latest',
  initialOffsets?: ReadonlyMap<number, KafkaOffset>,
  checkHighWatermark = true,
  partitions?: ReadonlySet<number>,
  checkLowWatermark = true,
): void {
  for (const bound of bounds) {
    if (partitions && !partitions.has(bound.partition)) {
      continue;
    }
    const committed = startOffset(
      checkpoints,
      bound.partition,
      initialOffset,
      bounds,
      initialOffsets?.get(bound.partition),
    );
    if (checkLowWatermark && committed < bound.low) {
      throw new KafkaLakehouseError(
        'OFFSET_RETENTION_GAP',
        `Partition ${bound.partition} retains offsets from ${bound.low}, ` +
          `but the lowest sink checkpoint is ${committed}`,
      );
    }
    if (checkHighWatermark) {
      // The minimum controls replay. A different destination may already
      // contain offsets from a broker history that has since been truncated.
      const explicit = initialOffsets?.get(bound.partition);
      let highest = committed;
      for (const checkpoint of checkpoints.values()) {
        const next = checkpoint.nextOffsets.get(bound.partition) ??
          (explicit === undefined ? undefined : offsetBigInt(explicit));
        if (next !== undefined && next > highest) {
          highest = next;
        }
        const pickedEnd = checkpoint.pickedOffsets?.get(bound.partition)?.at(-1)?.nextOffset;
        if (pickedEnd !== undefined && pickedEnd > highest) {
          highest = pickedEnd;
        }
      }
      if (highest > bound.high) {
        throw new KafkaLakehouseError(
          'OFFSET_REGRESSION',
          `Partition ${bound.partition} ends at ${bound.high}, ` +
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
