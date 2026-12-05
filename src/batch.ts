import { isDeepStrictEqual } from 'node:util';
import { KafkaLakehouseError } from './errors.js';
import { offsetBigInt, offsetPartition } from './offset-utils.js';
import { SKIPPED_ROW } from './skipped-row.js';
import type { KafkaRecord } from './types.js';

/** Drops exact duplicate deliveries and rejects conflicting records at one offset. */
export function deduplicateBatch(records: readonly KafkaRecord[]): KafkaRecord[] {
  const unique = new Map<string, KafkaRecord>();
  for (const record of records) {
    offsetPartition(record.partition);
    const offset = offsetBigInt(record.offset);
    const key = `${record.topic}\u0000${record.partition}\u0000${offset}`;
    const previous = unique.get(key);
    if (previous && !sameRecord(previous, record)) {
      throw new KafkaLakehouseError(
        'INVALID_ARGUMENT',
        `Kafka batch contains conflicting records at ${record.topic}/` +
          `${record.partition}/${offset}`,
      );
    }
    if (!previous) {
      unique.set(key, record);
    }
  }
  return [...unique.values()];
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
  const unique = new Map<string, { record: KafkaRecord; row: Row | typeof SKIPPED_ROW }>();
  for (let index = 0; index < records.length; index += 1) {
    const record = records[index]!;
    const inputRow = rows[index];
    if (inputRow !== SKIPPED_ROW &&
      (typeof inputRow !== 'object' || inputRow === null || Array.isArray(inputRow))) {
      throw new KafkaLakehouseError(
        'INVALID_ARGUMENT',
        `The row mapper must return an object for Kafka record ${index}`,
      );
    }
    const row = inputRow as Row | typeof SKIPPED_ROW;
    offsetPartition(record.partition);
    const offset = offsetBigInt(record.offset);
    const key = `${record.topic}\u0000${record.partition}\u0000${offset}`;
    const previous = unique.get(key);
    if (previous && (!sameRecord(previous.record, record) ||
      !isDeepStrictEqual(previous.row, row))) {
      throw new KafkaLakehouseError(
        'INVALID_ARGUMENT',
        `Kafka batch contains conflicting records at ${record.topic}/` +
          `${record.partition}/${offset}`,
      );
    }
    if (!previous) {
      unique.set(key, { record, row });
    }
  }
  const values = [...unique.values()];
  return { records: values.map(({ record }) => record), rows: values.map(({ row }) => row) };
}

function sameRecord(left: KafkaRecord, right: KafkaRecord): boolean {
  const normalize = (record: KafkaRecord) => ({
    ...record,
    offset: offsetBigInt(record.offset).toString(),
  });
  return isDeepStrictEqual(normalize(left), normalize(right));
}
