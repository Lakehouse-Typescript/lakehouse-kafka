import type { KafkaOffset, KafkaRecord, ResolvedKafkaSource, SinkCheckpoint } from './types.js';
import { KafkaLakehouseError } from './errors.js';
import { offsetBigInt } from './offset-utils.js';

export interface BatchContext {
  readonly source?: ResolvedKafkaSource;
  readonly checkpoints?: ReadonlyMap<string, SinkCheckpoint>;
  /** Broker cursor before reading each complete, possibly sparse, partition batch. */
  readonly readFrom?: ReadonlyMap<number, KafkaOffset>;
  /** Cancels admission and mapping. Publication always completes once started. */
  readonly signal?: AbortSignal;
}

/** Unique positions can arrive in any order. Count them instead of enumerating missing offsets. */
export function assertBatchCoverage(
  records: readonly KafkaRecord[], offsets: readonly bigint[],
  target: ReadonlyMap<number, bigint>, durable: ReadonlyMap<number, bigint>,
  checkpoints: ReadonlyMap<string, SinkCheckpoint>, readFrom?: ReadonlyMap<number, KafkaOffset>,
): void {
  const counts = new Map<number, bigint>();
  if (!readFrom || [...target.keys()].some((partition) => !readFrom.has(partition))) {
    for (const [index, record] of records.entries()) {
      const { partition } = record;
      if (offsets[index]! >= durable.get(partition)!) {
        counts.set(partition, (counts.get(partition) ?? 0n) + 1n);
      }
    }
  }
  for (const [partition, next] of target) {
    const start = durable.get(partition)!;
    if (next <= start) { continue; }
    const cursor = readFrom?.get(partition);
    if (cursor === undefined) {
      if (next - start === counts.get(partition)) { continue; }
    } else {
      const first = offsetBigInt(cursor);
      const known = [...checkpoints.values()].some((c) => c.nextOffsets.has(partition) &&
        c.nextOffsets.get(partition)! < first);
      if (!known && first < next) { continue; }
    }
    throw new KafkaLakehouseError('OFFSET_GAP',
      `Partition ${partition} has incomplete coverage from offset ${start} to ${next}. Supply the missing events or the verified Kafka read cursor.`);
  }
}

export async function awaitMapping<T>(work: Promise<T>, signal?: AbortSignal): Promise<T> {
  if (!signal) { return work; }
  let cancel!: () => void;
  const aborted = new Promise<never>((_, reject) => {
    cancel = () => reject(signal.reason);
    if (signal.aborted) { cancel(); }
    else { signal.addEventListener('abort', cancel, { once: true }); }
  });
  try {
    return await Promise.race([work, aborted]);
  } finally {
    signal.removeEventListener('abort', cancel);
  }
}
