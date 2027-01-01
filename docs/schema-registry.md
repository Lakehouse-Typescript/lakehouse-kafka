# Decode a Kafka record once for multiple tables

[Project overview](../README.md) · [Quick start](../README.md#quick-start-iceberg) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

Use `schemaRegistryMapper` with `SchemaRegistrySerde` to read Confluent-framed
Avro, JSON Schema, or Protobuf messages. The decoder uses the writer schema ID
in each frame, so a batch can contain several schema versions.

```sh
npm install lakehouse-kafka schema-registry-kafka
```

Create one mapper factory per decoding configuration. Here the Iceberg table
receives the order and the Delta table receives its Kafka position and schema ID.
Use the source and destination adapters from the [guide](../GUIDE.md).

```ts
import { KafkaLakehouseSink, schemaRegistryMapper } from 'lakehouse-kafka';
import { SchemaRegistryClient } from 'schema-registry-kafka/client';
import { SchemaRegistrySerde } from 'schema-registry-kafka/serde';

const registry = new SchemaRegistryClient({ baseUrl: 'http://localhost:8081' });
const serde = new SchemaRegistrySerde(registry);
const orders = schemaRegistryMapper(serde, { subject: 'orders-value' });

const sink = new KafkaLakehouseSink(source, [
  {
    adapter: iceberg,
    mapRecord: orders(({ value }) => {
      if (typeof value !== 'object' || value === null || Array.isArray(value)) {
        throw new TypeError('Expected an order');
      }
      return { ...value };
    }),
  },
  {
    adapter: delta,
    mapRecord: orders(({ schemaId }, record) => ({
      partition: record.partition,
      offset: BigInt(record.offset),
      writer_id: schemaId,
    })),
  },
]);
```

Each projection receives `(message, record, source)`. Treat the shared message
and its nested values as read-only. Each projection can return its own row,
return `undefined` to filter it, or work asynchronously. The same pattern works
with `KafkaLakehouseSink.atomicIceberg`.

## Pin the reader version

With a serde that supports reader selection, use a fixed version to give every
destination a consistent view of records written with older schemas. For example,
an Avro reader can supply defaults for added fields.

```ts
const ordersV2 = schemaRegistryMapper(serde, {
  reader: { subject: 'orders-value', version: 2 },
});
const audit = ordersV2(({ schemaId, reader }) => ({
  writer_id: schemaId,
  reader_id: reader!.id,
}));
```

The mapper verifies the requested subject, version and reader ID before running
the projection. `message.schemaId` always identifies the writer. Create a separate
factory for each additional reader version. Pass `subject` alongside `reader`
to select a different writer lookup context.

## Delivery and recovery

- All bindings made from the same factory share one decode per pending Kafka
  position per batch attempt. The scheduler retains promises for the current
  record and active mappings. `mappingConcurrency` bounds work across sinks.
- A Kafka tombstone advances the checkpoint and skips these projections. Use an
  ordinary `mapRecord` binding alongside them to keep a separate deletion log.
  A framed message whose decoded value is `null` still reaches the projection.
- A decoding error follows the [mapping failure policy](configuration.md).
  `onPoisonBatch` receives one failed position with all affected sinks. Returning
  `'skip'` after durable quarantine filters that position across all tables.
- A retry consults each table's checkpoint and decodes pending records afresh.
  The consumer group advances after every destination confirms its offsets.

For managed table schema evolution, see [Tableflow](https://www.npmjs.com/package/tableflow).
