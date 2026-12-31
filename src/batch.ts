import { isDeepStrictEqual } from 'node:util';
import { KafkaLakehouseError } from './errors.js';
import { offsetBigInt, offsetPartition } from './offset-utils.js';
import { SKIPPED_ROW } from './skipped-row.js';
import type { KafkaRecord } from './types.js';

/** Drops exact duplicate deliveries and rejects conflicting records at one offset. */
export function deduplicateBatch(records: readonly KafkaRecord[]): KafkaRecord[] {
  return deduplicateEntries(records, () => undefined, () => true).records;
}

export function deduplicateRecordsWithRows<Row extends Record<string, unknown>>(
  records: readonly KafkaRecord[],
  rows: readonly unknown[],
): { readonly records: KafkaRecord[]; readonly rows: (Row | typeof SKIPPED_ROW)[] } {
  if (records.length !== rows.length) {
    throw new KafkaLakehouseError(
      'INVALID_ARGUMENT',
      'The row mapper must return one row for every Kafka record',
    );
  }
  const entries = deduplicateEntries(records, (index) => {
    const row = rows[index];
    if (row !== SKIPPED_ROW &&
      (typeof row !== 'object' || row === null || Array.isArray(row))) {
      throw new KafkaLakehouseError(
        'INVALID_ARGUMENT',
        `The row mapper must return an object for Kafka record ${index}`,
      );
    }
    return row as Row | typeof SKIPPED_ROW;
  }, isDeepStrictEqual);
  return { records: entries.records, rows: entries.values };
}

export interface DeduplicatedCandidate<Row extends Record<string, unknown>> {
  readonly record: KafkaRecord;
  readonly row: Row | typeof SKIPPED_ROW;
}

export function deduplicateCandidates<Row extends Record<string, unknown>>(
  records: readonly KafkaRecord[],
  rows: readonly unknown[],
): DeduplicatedCandidate<Row>[] {
  const batch = deduplicateRecordsWithRows<Row>(records, rows);
  return batch.records.map((record, index) => ({ record, row: batch.rows[index]! }));
}

export function candidatesAfterCheckpoint<Row extends Record<string, unknown>>(
  candidates: readonly DeduplicatedCandidate<Row>[],
  nextOffsets: ReadonlyMap<number, bigint>,
): DeduplicatedCandidate<Row>[] {
  return candidates.filter(({ record }) =>
    offsetBigInt(record.offset) >= (nextOffsets.get(record.partition) ?? 0n));
}

export function assertRecordsMatchTopic(records: readonly KafkaRecord[], topic: string): void {
  const mismatchedTopic = records.find((record) => record.topic !== topic);
  if (mismatchedTopic) {
    throw new KafkaLakehouseError(
      'INVALID_ARGUMENT',
      `Record topic ${mismatchedTopic.topic} does not match source topic ${topic}`,
    );
  }
}

function deduplicateEntries<Value>(
  records: readonly KafkaRecord[],
  valueAt: (index: number) => Value,
  sameValue: (left: Value, right: Value) => boolean,
): { readonly records: KafkaRecord[]; readonly values: Value[] } {
  const topics = new Map<string, Map<number, Map<bigint, number>>>();
  const uniqueRecords: KafkaRecord[] = [];
  const uniqueValues: Value[] = [];
  for (let index = 0; index < records.length; index += 1) {
    const record = records[index]!;
    const value = valueAt(index);
    offsetPartition(record.partition);
    const offset = offsetBigInt(record.offset);
    let partitions = topics.get(record.topic);
    if (!partitions) {
      partitions = new Map();
      topics.set(record.topic, partitions);
    }
    let offsets = partitions.get(record.partition);
    if (!offsets) {
      offsets = new Map();
      partitions.set(record.partition, offsets);
    }
    const previousIndex = offsets.get(offset);
    if (previousIndex !== undefined && (
      !sameRecord(uniqueRecords[previousIndex]!, record) ||
      !sameValue(uniqueValues[previousIndex]!, value)
    )) {
      throw new KafkaLakehouseError(
        'INVALID_ARGUMENT',
        `Kafka batch contains conflicting records at ${record.topic}/` +
          `${record.partition}/${offset}`,
      );
    }
    if (previousIndex === undefined) {
      offsets.set(offset, uniqueRecords.length);
      uniqueRecords.push(record);
      uniqueValues.push(value);
    }
  }
  return { records: uniqueRecords, values: uniqueValues };
}

function sameRecord(left: KafkaRecord, right: KafkaRecord): boolean {
  const normalize = (record: KafkaRecord) => ({
    ...record,
    offset: offsetBigInt(record.offset).toString(),
  });
  return isDeepStrictEqual(normalize(left), normalize(right));
}
