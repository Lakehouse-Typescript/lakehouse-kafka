# Schema Registry decoding

Use `schema-registry-kafka` in a row mapper to decode Confluent-framed Avro,
JSON Schema, or Protobuf records. The decoder selects the schema ID in each
record, so records from different schema versions can be read together.

```sh
npm install lakehouse-kafka schema-registry-kafka
```

```ts
import { KafkaLakehouseSink } from 'lakehouse-kafka';
import { SchemaRegistryClient } from 'schema-registry-kafka/client';
import { SchemaRegistrySerde } from 'schema-registry-kafka/serde';

const registry = new SchemaRegistryClient({ baseUrl: 'http://localhost:8081' });
const serde = new SchemaRegistrySerde(registry);

// source and iceberg are the Kafka source and Iceberg adapter from the quick start.
const sink = new KafkaLakehouseSink(source, [{
  adapter: iceberg,
  mapRecord: async (record) => {
    if (record.value === null) return undefined;
    if (!(record.value instanceof Uint8Array)) throw new TypeError('Expected Kafka bytes');
    const decoded = await serde.decode(record.value);
    if (!decoded || typeof decoded.value !== 'object' || decoded.value === null || Array.isArray(decoded.value)) {
      throw new TypeError('Expected a record value');
    }
    return { ...decoded.value, schema_id: decoded.schemaId };
  },
}]);
```

The destination table needs fields matching the mapped row. This append
example filters tombstones. For a materializer that also manages supported
table schema evolution, see [Tableflow](https://www.npmjs.com/package/tableflow).
