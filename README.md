# Lakehouse Kafka - Kafka sinks for Iceberg, Delta Lake and Apache Paimon

Use Kafka Platform or KafkaJS to write each batch to one or more tables, including embedded Cassandra tables. Each table saves its partition offsets with the data. The consumer group advances once every destination confirms the batch.

Node.js 22.15+ · [`lakehouse-kafka` on npm](https://www.npmjs.com/package/lakehouse-kafka) · [Quick start](#quick-start-iceberg) · [Install from source](#install-from-source) · [Check a restart](#check-a-restart) · [Features](https://github.com/Lakehouse-Typescript/lakehouse-kafka/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/lakehouse-kafka/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

## Quick start (Iceberg)

Write two records to Iceberg and check that the sink saves offset `2` for the next read. Start in a fresh directory with a local SQLite catalog.

```sh
npm install lakehouse-kafka@latest iceberg-typescript@latest
```

Save this as `orders.mjs`. It creates an Iceberg table and writes records from offsets `0` and `1` of partition `0`.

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

Run `node orders.mjs` to print `2n`. The checkpoint stores the next offset to read, so this partition resumes at `2`.

## Check a restart

The [Kafka sink walkthrough](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs/blob/main/docs/guides/kafka-to-lakehouse.md) follows the same records through a table commit and a consumer checkpoint. Compare the next offset with the last written offset for each partition.

## Install from source

Run these commands from the repository root to test the package in a temporary project. The final command prints `IcebergSinkAdapter`, confirming that the installed package exports it.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
(cd "$app" && node --input-type=module -e "import { IcebergSinkAdapter } from 'lakehouse-kafka'; console.log(IcebergSinkAdapter.name)")
```

## Guides

[Connect a Kafka consumer](https://github.com/Lakehouse-Typescript/lakehouse-kafka/blob/main/GUIDE.md#quick-start-iceberg) · [Write to both formats](docs/local-workflow.md) · [Commit multiple Iceberg tables](https://github.com/Lakehouse-Typescript/lakehouse-kafka/blob/main/GUIDE.md#commit-multiple-iceberg-tables-together) · [Decode records](docs/schema-registry.md) · [Resume a Paimon stream](docs/paimon.md) · [Serve the latest order in Cassandra](docs/cassandra.md)
