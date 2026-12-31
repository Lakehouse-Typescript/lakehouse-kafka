import { KafkaLakehouseError } from './errors.js';
import type { SinkCheckpoint } from './types.js';

export type WriterProgress = Pick<SinkCheckpoint, 'nextOffsets' | 'writerEpoch'>;

/** A restore can keep every offset but remove the epoch that fenced an older writer. */
export function assertWriterProgress(sink: string, previous: WriterProgress, current: WriterProgress): void {
  assertOffsetProgress(sink, previous.nextOffsets, current.nextOffsets);
  if (current.writerEpoch < previous.writerEpoch) {
    throw new KafkaLakehouseError(
      'WRITER_FENCED',
      `Checkpoint for ${sink} moved back from writer epoch ${previous.writerEpoch} to ${current.writerEpoch}`,
    );
  }
}

export function assertOffsetProgress(
  sink: string,
  previous: ReadonlyMap<number, bigint>,
  current: ReadonlyMap<number, bigint>,
): void {
  for (const [partition, next] of previous) {
    const actual = current.get(partition) ?? 0n;
    if (actual < next) {
      throw new KafkaLakehouseError(
        'OFFSET_REGRESSION',
        `Checkpoint for ${sink} partition ${partition} moved back from ${next} to ${actual}`,
      );
    }
  }
}

export function offsetBigInt(value: string | number | bigint): bigint {
  if (typeof value === 'number' && !Number.isSafeInteger(value)) {
    throw new KafkaLakehouseError(
      'INVALID_ARGUMENT',
      `Kafka offset must be a safe integer when provided as a number: ${String(value)}`,
    );
  }
  try {
    if (typeof value !== 'bigint' && typeof value !== 'number' &&
      (typeof value !== 'string' || !/^\d+$/u.test(value))) {
      throw new Error('expected a decimal integer');
    }
    const offset = typeof value === 'bigint' ? value : BigInt(value);
    if (offset < 0n) {
      throw new Error('negative');
    }
    return offset;
  } catch (cause) {
    throw new KafkaLakehouseError(
      'INVALID_ARGUMENT',
      `Kafka offset must be a non-negative integer: ${String(value)}`,
      { cause },
    );
  }
}

export function offsetPartition(value: number): void {
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new KafkaLakehouseError(
      'INVALID_ARGUMENT',
      `Kafka partition must be a non-negative integer: ${value}`,
    );
  }
}

export function mergeNextOffsets(
  current: ReadonlyMap<number, bigint>,
  records: readonly { readonly partition: number; readonly offset: string | number | bigint }[],
): Map<number, bigint> {
  const next = new Map(current);
  for (const record of records) {
    offsetPartition(record.partition);
    const offset = offsetBigInt(record.offset) + 1n;
    if (offset > (next.get(record.partition) ?? 0n)) {
      next.set(record.partition, offset);
    }
  }
  return next;
}

export function recordsAfterCheckpoint<T extends {
  readonly partition: number;
  readonly offset: string | number | bigint;
}>(
  records: readonly T[],
  offsets: ReadonlyMap<number, bigint>,
): T[] {
  return records.filter((record) => {
    offsetPartition(record.partition);
    return offsetBigInt(record.offset) >= (offsets.get(record.partition) ?? 0n);
  });
}

export function sortedOffsetObject(offsets: ReadonlyMap<number, bigint>): Record<string, string> {
  return Object.fromEntries(
    [...offsets].sort(([left], [right]) => left - right)
      .map(([partition, offset]) => [String(partition), offset.toString()]),
  );
}

export function lowestNextOffset(
  checkpoints: Iterable<SinkCheckpoint>,
  partition: number,
  missingOffset = 0n,
): bigint {
  let minimum: bigint | undefined;
  for (const checkpoint of checkpoints) {
    const next = checkpoint.nextOffsets.get(partition) ?? missingOffset;
    if (minimum === undefined || next < minimum) {
      minimum = next;
    }
  }
  return minimum ?? missingOffset;
}
