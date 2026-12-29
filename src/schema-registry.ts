import { KafkaLakehouseError } from './errors.js';
import type { KafkaRecord, ResolvedKafkaSource, SinkBinding } from './types.js';

export interface SchemaRegistryMapperOptions {
  /** Subject used for writer schema lookup, including the registry context. */
  readonly subject?: string;
  /** Resolve messages against a fixed reader version. */
  readonly reader?: { readonly subject: string; readonly version: number };
}

export interface SchemaRegistryMessage {
  /** The writer schema ID in the Kafka frame. */
  readonly schemaId: number;
  readonly schemaType: 'AVRO' | 'JSON' | 'PROTOBUF';
  readonly value: unknown;
  readonly messageName?: string;
  readonly reader?: { readonly subject: string; readonly version: number; readonly id: number };
}

/** Compatible with SchemaRegistrySerde from schema-registry-kafka/serde. */
export interface SchemaRegistryDecoder {
  decode(bytes: Uint8Array, options: SchemaRegistryMapperOptions): Promise<SchemaRegistryMessage | null>;
}

type Mapper = SinkBinding['mapRecord'];
export type SchemaRegistryProjection = (
  message: SchemaRegistryMessage,
  record: KafkaRecord<Uint8Array>,
  source: ResolvedKafkaSource,
) => ReturnType<Mapper>;

type Decode = (bytes: Uint8Array) => Promise<SchemaRegistryMessage>;
type Pending = Map<Decode, Promise<SchemaRegistryMessage>>;
const shared = Symbol('shared schema registry mapping');
type SharedMapper = Mapper & {
  [shared]?: (record: KafkaRecord, source: ResolvedKafkaSource, pending: Pending) => ReturnType<Mapper>;
};

/**
 * Reuse the returned factory for each destination that reads the same message.
 * Projections share the decoded value and should treat it as read-only.
 * Kafka tombstones advance the checkpoint without producing a row.
 */
export function schemaRegistryMapper(
  serde: SchemaRegistryDecoder,
  options: SchemaRegistryMapperOptions = {},
): (project: SchemaRegistryProjection) => Mapper {
  if (typeof serde?.decode !== 'function') {
    throw new KafkaLakehouseError('INVALID_ARGUMENT', 'A Schema Registry decoder is required');
  }
  const { subject, reader } = options;
  if (subject !== undefined && (typeof subject !== 'string' || !subject.trim())) {
    throw new KafkaLakehouseError('INVALID_ARGUMENT', 'A non-empty writer subject is required');
  }
  if (reader !== undefined && (typeof reader?.subject !== 'string' || !reader.subject.trim() ||
    !Number.isSafeInteger(reader.version) || reader.version < 1)) {
    throw new KafkaLakehouseError('INVALID_ARGUMENT', 'A reader needs a subject and a positive integer version');
  }
  const settings = Object.freeze({
    ...(subject !== undefined && { subject }),
    ...(reader && { reader: Object.freeze({ ...reader }) }),
  });
  const decode: Decode = async (bytes) => {
    const message = await serde.decode(bytes, settings);
    if (!message) throw new TypeError('Expected a decoded message for a non-null Kafka value');
    const expected = settings.reader;
    if (expected && (message.reader?.subject !== expected.subject || message.reader.version !== expected.version ||
      !Number.isInteger(message.reader.id) || message.reader.id < 0 || message.reader.id > 0x7fff_ffff)) {
      throw new TypeError(`Decoder did not confirm reader ${expected.subject} version ${expected.version}`);
    }
    return message;
  };
  return (project) => {
    if (typeof project !== 'function') {
      throw new KafkaLakehouseError('INVALID_ARGUMENT', 'A Schema Registry projection is required');
    }
    function map(record: KafkaRecord, source: ResolvedKafkaSource, pending?: Pending) {
      if (record.value === null) return undefined;
      if (!(record.value instanceof Uint8Array)) throw new TypeError('Expected Kafka value bytes');
      let message = pending?.get(decode);
      if (!message) {
        message = decode(record.value);
        pending?.set(decode, message);
      }
      return message.then((decoded) => project(decoded, record as KafkaRecord<Uint8Array>, source));
    }
    const mapper: SharedMapper = (record, source) => map(record, source);
    mapper[shared] = map;
    return mapper;
  };
}

/** @internal Create one dispatcher per batch, including retries and concurrent batches. */
export function createBatchMapper() {
  const pending: Pending = new Map();
  let current: KafkaRecord | undefined;
  return (mapper: SharedMapper, record: KafkaRecord, source: ResolvedKafkaSource) => {
    if (!mapper[shared]) return mapper(record, source);
    // The scheduler dispatches every sink for a record before starting the next record.
    // Each projection takes its own reference to the promise before yielding to the next worker.
    if (current !== record) {
      pending.clear();
      current = record;
    }
    return mapper[shared](record, source, pending);
  };
}
