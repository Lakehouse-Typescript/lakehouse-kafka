import { KafkaLakehouseError } from './errors.js';
import type { ResolvedKafkaSource, SinkCheckpoint } from './types.js';

export function encodeStreamCheckpoint(source: ResolvedKafkaSource, offsets: ReadonlyMap<number, bigint>, epoch: bigint, streamId?: string): string {
  return JSON.stringify({
    v: 1, topic: source.topic, identity: source.topicIdentity, epoch: String(epoch),
    streamId,
    offsets: [...offsets].map(([partition, next]) => [partition, String(next)]),
  });
}

export function parseStreamCheckpoint(
  format: 'Cassandra' | 'Paimon', name: string, source: ResolvedKafkaSource, saved: string | null,
): SinkCheckpoint & { readonly streamId?: string } {
  const nextOffsets = new Map<number, bigint>();
  if (saved === null) { return { sink: name, nextOffsets, writerEpoch: 0n, initialized: false }; }
  const invalid = () => new KafkaLakehouseError('INVALID_CHECKPOINT', 'Invalid ' + format + ' checkpoint for ' + name);
  let value;
  try { value = JSON.parse(saved); } catch { throw invalid(); }
  if (value?.v !== 1 || value.topic !== source.topic || typeof value.identity !== 'string' || !value.identity ||
      typeof value.epoch !== 'string' || !/^\d+$/u.test(value.epoch) || !Array.isArray(value.offsets)) { throw invalid(); }
  if (format === 'Paimon' && (typeof value.streamId !== 'string' || !value.streamId.trim() || !value.offsets.length)) {
    throw invalid();
  }
  for (const entry of value.offsets) {
    if (!Array.isArray(entry) || entry.length !== 2 || !Number.isSafeInteger(entry[0]) || entry[0] < 0 ||
      nextOffsets.has(entry[0]) || typeof entry[1] !== 'string' || !/^\d+$/u.test(entry[1])) { throw invalid(); }
    nextOffsets.set(entry[0], BigInt(entry[1]));
  }
  if (value.identity !== source.topicIdentity) {
    throw new KafkaLakehouseError('TOPIC_RECREATED', format + ' checkpoint belongs to a different topic identity');
  }
  return {
    sink: name, topicIdentity: value.identity, nextOffsets, writerEpoch: BigInt(value.epoch), initialized: true,
    ...(format === 'Paimon' && { streamId: value.streamId }),
  };
}
