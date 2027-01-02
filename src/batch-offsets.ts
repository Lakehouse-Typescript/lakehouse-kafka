import { KafkaLakehouseError } from './errors.js';
import { offsetBigInt } from './checkpoint.js';
import { offsetPartition } from './offset-utils.js';
import type { KafkaHeaders, KafkaRecord } from './types.js';

export interface KafkaSinkMessage {
  readonly key?: Uint8Array | string | null;
  readonly value: Uint8Array | string | null;
  readonly offset: string;
  readonly timestamp?: string;
  readonly headers?: KafkaHeaders;
}

export interface KafkaSinkBatch {
  readonly topic: string;
  readonly partition: number;
  readonly fetchedOffset?: string;
  readonly messages: readonly KafkaSinkMessage[];
}

export type KafkaSinkInitialOffset = 'earliest' | 'latest' | `by_duration:${string}`;

const durationPattern = /^P(?:(\d+)D)?(?:T(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)(?:[.,](\d{1,9}))?S)?)?$/i;

export function initialOffsetTimestamp(initialOffset: KafkaSinkInitialOffset): bigint {
  const duration = initialOffset.slice('by_duration:'.length);
  if (duration.length > 128) {
    throw new KafkaLakehouseError('INVALID_ARGUMENT', 'initialOffset by_duration exceeds the supported length');
  }
  const match = durationPattern.exec(duration);
  if (!match) {
    throw new KafkaLakehouseError(
      'INVALID_ARGUMENT',
      'initialOffset by_duration must use a non-negative ISO-8601 duration such as PT15M or P2DT3H',
    );
  }
  const [, daysValue, hoursValue, minutesValue, secondsValue, fractionValue] = match;
  const hasDay = daysValue !== undefined;
  const hasHours = hoursValue !== undefined;
  const hasMinutes = minutesValue !== undefined;
  const hasSeconds = secondsValue !== undefined;
  if ((!hasDay && !hasHours && !hasMinutes && !hasSeconds) ||
    (/[t]/iu.test(duration) && !hasHours && !hasMinutes && !hasSeconds)) {
    throw new KafkaLakehouseError('INVALID_ARGUMENT', 'initialOffset by_duration must include a time unit');
  }
  const durationNanoseconds = (BigInt(daysValue ?? '0') * 86_400n +
    BigInt(hoursValue ?? '0') * 3_600n + BigInt(minutesValue ?? '0') * 60n +
    BigInt(secondsValue ?? '0')) * 1_000_000_000n +
    BigInt((fractionValue ?? '').padEnd(9, '0') || '0');
  const durationMilliseconds = durationNanoseconds / 1_000_000n +
    (durationNanoseconds % 1_000_000n === 0n ? 0n : 1n);
  const timestamp = BigInt(Date.now()) - durationMilliseconds;
  if (timestamp < 0n) {
    throw new KafkaLakehouseError(
      'INVALID_ARGUMENT',
      'initialOffset by_duration resolves to a timestamp before the Unix epoch',
    );
  }
  return timestamp;
}

export function timestampOffsetsByPartition(offsets: unknown): Map<number, bigint> {
  if (!Array.isArray(offsets)) {
    throw new KafkaLakehouseError(
      'INVALID_ARGUMENT',
      'fetchOffsetsAtTimestamp must return an array of partition offsets',
    );
  }
  const result = new Map<number, bigint>();
  for (const value of offsets) {
    if (typeof value !== 'object' || value === null) {
      throw new KafkaLakehouseError(
        'INVALID_ARGUMENT',
        'fetchOffsetsAtTimestamp returned an invalid partition offset',
      );
    }
    const entry = value as { readonly partition?: unknown; readonly offset?: unknown };
    if (typeof entry.partition !== 'number') {
      throw new KafkaLakehouseError('INVALID_ARGUMENT', 'Timestamp offsets require a valid partition');
    }
    offsetPartition(entry.partition);
    if (typeof entry.offset !== 'bigint' || entry.offset < -1n) {
      throw new KafkaLakehouseError(
        'INVALID_ARGUMENT',
        'Timestamp offsets must be non-negative integers or -1 when no record matches',
      );
    }
    if (result.has(entry.partition)) {
      throw new KafkaLakehouseError(
        'INVALID_ARGUMENT',
        `fetchOffsetsAtTimestamp returned partition ${entry.partition} more than once`,
      );
    }
    result.set(entry.partition, entry.offset);
  }
  return result;
}

export function recordsFromBatch(batch: KafkaSinkBatch): KafkaRecord[] {
  return batch.messages.map((message) => ({
    topic: batch.topic,
    partition: batch.partition,
    offset: message.offset,
    ...(message.key !== undefined && { key: message.key }),
    value: message.value,
    ...(message.timestamp !== undefined && { timestamp: message.timestamp }),
    ...(message.headers && { headers: message.headers }),
  }));
}

export function validateBatchOffsets(batch: KafkaSinkBatch): bigint {
  const first = offsetBigInt(batch.messages[0]!.offset);
  const fetched = batch.fetchedOffset === undefined ? first : offsetBigInt(batch.fetchedOffset);
  if (fetched > first) {
    throw new KafkaLakehouseError(
      'INVALID_ARGUMENT',
      `Kafka delivered offset ${first} before fetched offset ${fetched} for partition ${batch.partition}`,
    );
  }
  let previous = first;
  for (let index = 1; index < batch.messages.length; index += 1) {
    const offset = offsetBigInt(batch.messages[index]!.offset);
    if (offset <= previous) {
      throw new KafkaLakehouseError(
        'INVALID_ARGUMENT',
        `Kafka delivered offsets ${previous} and ${offset} out of order for partition ${batch.partition}`,
      );
    }
    previous = offset;
  }
  return fetched;
}
