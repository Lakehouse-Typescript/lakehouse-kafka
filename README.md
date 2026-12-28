# Lakehouse Kafka — Kafka sink for Apache Iceberg and Delta Lake

Stream records from Kafka Platform or KafkaJS into Apache Iceberg and Delta Lake tables. Each destination saves its partition offsets with the data. The consumer group advances once all destinations confirm the batch.

Node.js 22.15+ · [`lakehouse-kafka` on npm](https://www.npmjs.com/package/lakehouse-kafka) · [Quick start](#quick-start-iceberg) · [Features](https://github.com/Lakehouse-Typescript/lakehouse-kafka/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/lakehouse-kafka/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

## Quick start (Iceberg)

In a fresh directory, install the current releases of the sink and Iceberg library.

```sh
npm install lakehouse-kafka@latest iceberg-typescript@latest
```

Save this as `orders.mjs` to try a batch locally with a SQLite catalog. The example uses two sample Kafka records from partition zero.

```js
import { SQLiteCatalog } from 'iceberg-typescript/catalog-sql';
import { defineSchema, required } from 'iceberg-typescript';
import { IcebergSinkAdapter } from 'lakehouse-kafka';

const catalog = await SQLiteCatalog.open('catalog.db', { warehouse: './warehouse' });
try {
  const table = { namespace: ['shop'], name: 'orders' };
  await catalog.createNamespace(table.namespace);
  await catalog.createTable(table, defineSchema([required('id', 'long')]));

  const source = { topic: 'orders', groupId: 'sink', topicIdentity: 'orders-1' };
  const sink = new IcebergSinkAdapter(catalog, table, source);
  const records = ['0', '1'].map(offset => ({
    topic: 'orders', partition: 0, offset, key: null,
    value: Buffer.from(offset), timestamp: '1700000000000',
  }));
  await sink.writeBatch(records, [{ id: 1n }, { id: 2n }]);
  console.log((await sink.checkpoint()).nextOffsets.get(0));
} finally {
  catalog.close();
}
```

Run `node orders.mjs`. The checkpoint prints `2n`, the next offset to read after committing offsets 0 and 1.

## Guides

[Connect a Kafka consumer](https://github.com/Lakehouse-Typescript/lakehouse-kafka/blob/main/GUIDE.md#quick-start-iceberg) · [Write to both formats](docs/local-workflow.md) · [Commit multiple Iceberg tables](https://github.com/Lakehouse-Typescript/lakehouse-kafka/blob/main/GUIDE.md#commit-multiple-iceberg-tables-together) · [Decode records](docs/schema-registry.md)
