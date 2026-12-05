import { offsetBigInt } from './offset-utils.js';

interface CompletedBatchEnd {
  readonly batchSize: number;
  readonly durableNext: bigint;
}

interface ProcessedBatchEnd {
  readonly firstOffset?: string;
  readonly lastOffset: string;
  readonly batchSize: number;
  readonly durableNext: bigint;
}

/** Tracks assignment positions and KafkaJS batch completion signals per partition. */
export class KafkaPartitionProgress {
  private readonly starts = new Map<number, bigint>();
  private readonly filteredNextOffsets = new Map<number, bigint>();
  private readonly completedBatchEnds = new Map<number, CompletedBatchEnd>();
  private readonly sought = new Set<string>();

  clearAssignment(): void {
    this.starts.clear();
    this.filteredNextOffsets.clear();
    this.sought.clear();
    this.completedBatchEnds.clear();
  }

  assign(partition: number, nextOffset: bigint): void {
    this.starts.set(partition, nextOffset);
    this.filteredNextOffsets.set(partition, nextOffset);
    this.markSought(partition, nextOffset);
  }

  assignmentStart(partition: number): bigint | undefined {
    return this.starts.get(partition);
  }

  assignmentStarts(): ReadonlyMap<number, bigint> {
    return new Map(this.starts);
  }

  filteredNext(partition: number, fallback?: bigint): bigint | undefined {
    return this.filteredNextOffsets.get(partition) ?? fallback;
  }

  advanceFilteredNext(partition: number, nextOffset: bigint): void {
    const current = this.filteredNextOffsets.get(partition);
    if (current === undefined || nextOffset > current) {
      this.filteredNextOffsets.set(partition, nextOffset);
    }
  }

  hasSought(partition: number, offset: bigint): boolean {
    return this.sought.has(this.seekKey(partition, offset));
  }

  markSought(partition: number, offset: bigint): void {
    this.sought.add(this.seekKey(partition, offset));
  }

  recordCompletedBatch(partition: number, batchSize: number, durableNext: bigint): void {
    this.completedBatchEnds.set(partition, { batchSize, durableNext });
  }

  onProcessedBatchEnd(
    partition: number,
    completion: ProcessedBatchEnd,
  ): void {
    const currentPosition = this.filteredNextOffsets.get(partition);
    if (currentPosition === undefined) {
      return;
    }
    const filteredNext = offsetBigInt(completion.lastOffset) + 1n;
    if (completion.batchSize === 0) {
      if (completion.firstOffset === currentPosition.toString() && filteredNext > currentPosition) {
        this.filteredNextOffsets.set(partition, filteredNext);
      }
      return;
    }
    const completedBatch = this.completedBatchEnds.get(partition);
    this.completedBatchEnds.delete(partition);
    if (completedBatch && completedBatch.batchSize === completion.batchSize &&
      completion.durableNext >= completedBatch.durableNext &&
      completion.durableNext >= currentPosition && filteredNext > completedBatch.durableNext) {
      this.filteredNextOffsets.set(partition, filteredNext);
    }
  }

  private seekKey(partition: number, offset: bigint): string {
    return `${partition}:${offset}`;
  }
}
