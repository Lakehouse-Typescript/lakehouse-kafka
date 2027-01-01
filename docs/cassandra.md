# Keep the latest order in embedded Cassandra

[Project overview](../README.md) · [Quick start](../README.md#quick-start-iceberg) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

A Delta table can keep every order event while an embedded Cassandra table
serves the most recent value by primary key. Both destinations can read the
same [decoded Kafka record](schema-registry.md). Each stores its own progress.

Use a keyspace session from a local build of
`cassandra-typescript` with `readStreamCheckpoint` and
`commitStreamBatch`. Create the table once.

```sql
CREATE TABLE shop.orders (id bigint PRIMARY KEY, customer text, currency text);
```

With an open database, a Delta table and a Schema Registry serializer, bind
both projections to one reader.

```ts
import { CassandraSinkAdapter, DeltaSinkAdapter, KafkaLakehouseSink, schemaRegistryMapper } from 'lakehouse-kafka';

const source = { topic: 'orders', groupId: 'shop', topicIdentity: 'orders-1' };
const current = new CassandraSinkAdapter(db.session('shop'), source, {
  table: 'orders', columns: ['id', 'customer', 'currency'],
});
const history = new DeltaSinkAdapter<{ writer: number }>(table, source);
const project = schemaRegistryMapper(serde, {
  reader: { subject: 'orders-value', version: 2 },
});
const sink = new KafkaLakehouseSink(source, [
  { adapter: current, mapRecord: project(({ value }) => {
    if (!value || typeof value !== 'object' || !('id' in value) ||
        !('customer' in value) || !('currency' in value)) throw new TypeError('Expected an order');
    return { id: value.id, customer: value.customer, currency: value.currency };
  }) },
  { adapter: history, mapRecord: project(({ schemaId }) => ({ writer: schemaId })) },
], { writerEpoch: 1n, mappingConcurrency: 4 });
```

## Ordering and ownership

- Route every update for one primary key to the same Kafka partition. Supply
  records in partition offset order. Upserts in a batch receive ordered write
  timestamps, so the last update wins even when its text sorts first.
- Use the exact unqualified table and column names, including every primary key
  column. Values bind as CQL parameters. An explicit `null` clears a regular
  column. Each mapped row must supply all configured columns.
- Give the adapter its own table. Cassandra applies last-write-wins timestamps,
  so a future-dated external write can stay visible. `insertedRows` counts
  submitted upserts. Several writes can update one key.
- A Kafka tombstone or a projection returning `undefined` advances progress
  and keeps the current row. Model a business deletion explicitly, for example
  with a status column.

## Restart and replay

Each Cassandra journal frame stores the ordered upserts together with the
next offset per partition and the writer epoch. A compare-and-set protects the
checkpoint from competing writers. On a conflict, reload progress and replay
the batch through the coordinator. The group can advance when every destination
confirms the records.

The checkpoint belongs to the table and `sourceId`, which defaults to the
topic name. Use a stable topic identity and a dedicated session for the
keyspace. Save the table ID returned by `session.readStreamCheckpoint(table, key)`
and supply `expectedTableId` on restart to detect table replacement. The ID is
the same for every checkpoint key on that table.

Treat `TRUNCATE` as a stream reset. It clears rows, offsets and epochs while
keeping the table ID. Stop writers, choose the replay position, and start a
fresh adapter and consumer together.
