import { KafkaLakehouseError } from './errors.js';
import { assertWriterProgress, offsetBigInt } from './offset-utils.js';
import type { KafkaRecord, OffsetRange, SinkCheckpoint } from './types.js';

export type StoredOffsetRange = readonly [number, string, string];

export function parseOffsetRanges(value: unknown): readonly StoredOffsetRange[] | undefined {
  if (value === undefined) {
    return undefined;
  }
  if (!Array.isArray(value)) {
    throw new Error('Malformed offset ranges');
  }
  return value.map((entry) => {
    if (!Array.isArray(entry) || entry.length !== 3) {
      throw new Error('Malformed offset range');
    }
    const [partition, start, end] = entry as unknown[];
    if (typeof partition !== 'number' || !Number.isSafeInteger(partition) || partition < 0 ||
      typeof start !== 'string' || !/^\d+$/u.test(start) ||
      typeof end !== 'string' || !/^\d+$/u.test(end) || BigInt(start) >= BigInt(end)) {
      throw new Error('Malformed offset range');
    }
    return [partition, start, end] as const;
  });
}

function mergeRanges(ranges: OffsetRange[]): OffsetRange[] {
  ranges.sort((left, right) => left.partition - right.partition ||
    (left.firstOffset < right.firstOffset ? -1 : left.firstOffset > right.firstOffset ? 1 : 0));
  const merged: OffsetRange[] = [];
  for (const range of ranges) {
    const last = merged.at(-1);
    if (last?.partition === range.partition && last.nextOffset >= range.firstOffset) {
      if (range.nextOffset > last.nextOffset) {
        merged[merged.length - 1] = { ...last, nextOffset: range.nextOffset };
      }
    } else {
      merged.push(range);
    }
  }
  return merged;
}

function decodeRanges(ranges: readonly StoredOffsetRange[]): OffsetRange[] {
  return ranges.map(([partition, start, end]) => ({
    partition, firstOffset: BigInt(start), nextOffset: BigInt(end),
  }));
}

function encodeRanges(ranges: readonly OffsetRange[]): StoredOffsetRange[] {
  return ranges.map(({ partition, firstOffset, nextOffset }) =>
    [partition, firstOffset.toString(), nextOffset.toString()]);
}

export function batchOffsetRanges(
  records: readonly Pick<KafkaRecord, 'partition' | 'offset'>[],
): StoredOffsetRange[] {
  // Kafka normally delivers contiguous runs. Sort and merge only the runs,
  // preserving holes and handling out-of-order input from direct callers.
  const ranges: OffsetRange[] = [];
  let run: { partition: number; firstOffset: bigint; nextOffset: bigint } | undefined;
  for (const { partition, offset } of records) {
    const position = offsetBigInt(offset);
    if (run?.partition === partition && run.nextOffset === position) {
      run.nextOffset = position + 1n;
    } else {
      run = { partition, firstOffset: position, nextOffset: position + 1n };
      ranges.push(run);
    }
  }
  return encodeRanges(mergeRanges(ranges));
}

/** Advance only through covered positions, retaining published ranges beyond a gap. */
export function reconcileOffsetRanges(
  next: Map<number, bigint>,
  ranges: readonly StoredOffsetRange[],
): StoredOffsetRange[] {
  const pending: OffsetRange[] = [];
  for (const range of mergeRanges(decodeRanges(ranges))) {
    const current = next.get(range.partition) ?? 0n;
    if (range.firstOffset > current) {
      pending.push(range);
    } else if (range.nextOffset > current) {
      next.set(range.partition, range.nextOffset);
    }
  }
  return encodeRanges(pending);
}

export function indexOffsetRanges(
  ranges: readonly StoredOffsetRange[],
): ReadonlyMap<number, readonly OffsetRange[]> {
  const index = new Map<number, OffsetRange[]>();
  for (const range of mergeRanges(decodeRanges(ranges))) {
    const existing = index.get(range.partition);
    if (existing) {
      existing.push(range);
    } else {
      index.set(range.partition, [range]);
    }
  }
  return index;
}

export function isPickedOffset(checkpoint: SinkCheckpoint, partition: number, offset: bigint): boolean {
  const ranges = checkpoint.pickedOffsets?.get(partition);
  if (!ranges) {
    return false;
  }
  let start = 0;
  let end = ranges.length;
  while (start < end) {
    const middle = start + Math.floor((end - start) / 2);
    const range = ranges[middle]!;
    if (offset < range.firstOffset) {
      end = middle;
    } else if (offset >= range.nextOffset) {
      start = middle + 1;
    } else {
      return true;
    }
  }
  return false;
}

/** A published range can join the contiguous prefix or a larger merged range. */
export function assertCheckpointProgress(previous: SinkCheckpoint, current: SinkCheckpoint): void {
  assertWriterProgress(previous.sink, previous, current);
  if (!previous.pickedOffsets) return;
  for (const [partition, ranges] of previous.pickedOffsets) {
    const next = current.nextOffsets.get(partition) ?? 0n;
    const retained = current.pickedOffsets?.get(partition) ?? [];
    let index = 0;
    for (const range of ranges) {
      if (range.nextOffset <= next) continue;
      // Both lists are sorted and coalesced. Compare whole intervals even for very large offsets.
      while (index < retained.length && retained[index]!.nextOffset <= range.firstOffset) index++;
      const match = retained[index];
      if (!match || match.firstOffset > range.firstOffset || match.nextOffset < range.nextOffset) {
        throw new KafkaLakehouseError(
          'OFFSET_REGRESSION',
          `Checkpoint for ${previous.sink} partition ${partition} lost picked offsets ` +
            `in [${range.firstOffset}, ${range.nextOffset})`,
        );
      }
    }
  }
}
