# Kafka consumers, lakehouse sinks and checkpoints

[Project overview](README.md) · [Quick start](README.md#quick-start-iceberg) · [Features](FEATURES.md)

- [Data flow](#data-flow)
- [Install](#install)
- [Quick start: Iceberg](#quick-start-iceberg)
- [Configure the consumer](#configure-the-consumer)
- [Read a partially confirmed batch](#read-a-partially-confirmed-batch)
- [Read progress after a batch](#read-progress-after-a-batch)
- [Documentation](#documentation)
- [Checks](#checks)
- [Narrow caught errors](#narrow-caught-errors)
- [Development](#development)

## Data flow

```mermaid
flowchart TD
  K[Kafka records] --> S[Write records to each selected table]
  S -->|Every write succeeds| C[Save the Kafka group offset]
  S -->|A write needs a retry| R[Resume from saved table positions]
  R --> S
```

Each table checkpoint stores the next Kafka offset to read for each partition.
The consumer group offset advances after every selected table saves its rows.

Custom adapters must return a non-negative `bigint` for `writerEpoch` and
a `ReadonlyMap<number, bigint>` for `nextOffsets`. Partition numbers must be
non-negative safe integers. Each next offset must be a non-negative `bigint`.
The same rules apply to cached checkpoints and write acknowledgements.
An invalid position stops delivery with `INVALID_CHECKPOINT` before the
consumer can acknowledge the batch. Correct the checkpoint before resuming.

| Table format | Where the checkpoint is saved |
| --- | --- |
| Iceberg | In the same table commit as the rows. |
| Delta Lake | In transaction markers saved in the table. |

When the table supports `appendWithTransactions`, the Delta adapter saves
all pending partitions in one table version. Each partition keeps its own
transaction marker, including partitions with only skipped rows. On a
conflict the adapter refreshes the table and writes only the remaining
offsets. Older tables continue to commit one partition at a time.

The Delta adapter checks the topic identity, writer epoch, partition and
next offset before it confirms a batch. On `INVALID_CHECKPOINT`, compare
the source's transaction markers with the last verified Kafka offsets.
Restore matching history and replay from the earliest unconfirmed record.

## Install

Choose a consumer and a table format below. Each command installs the peers
for that pipeline. For both destinations, include both table packages.

| Consumer | Iceberg sink | Delta sink |
| --- | --- | --- |
| Kafka Platform | `npm install lakehouse-kafka kafka-platform iceberg-typescript` | `npm install lakehouse-kafka kafka-platform delta-typescript` |
| KafkaJS | `npm install lakehouse-kafka kafkajs iceberg-typescript` | `npm install lakehouse-kafka kafkajs delta-typescript` |

Use Node.js 22.15 or later for Iceberg and Delta sinks. Add one sink adapter
per destination to `KafkaLakehouseSink`.

The Iceberg adapter works with any compatible Iceberg catalog client. Use
`iceberg-catalog` and `iceberg-sql` when you want the local REST catalog shown
in the [local workflow](docs/local-workflow.md).

Before you run the example, create a Kafka topic and an Iceberg table. The
table must have columns that match the rows returned by `mapRecord` below.
Return `undefined` from `mapRecord` to filter a record while the sink advances
its Kafka checkpoint.

## Quick start: Iceberg

This example reads the `orders` topic and writes to `bronze.orders`. Save
it as `orders.mts` and run `node --experimental-strip-types orders.mts` after
configuring the environment below. The mapper reuses one UTF-8 decoder
and keeps each Kafka offset as a `bigint`.

Set these environment variables:

- `KAFKA_BROKERS`: Kafka broker addresses, separated by commas.
- `KAFKA_TOPIC_IDENTITY`: a stable ID for this topic. Change it if you recreate the topic.
- `ICEBERG_REST_URL`, `ICEBERG_REST_TOKEN`, and `ICEBERG_WAREHOUSE`: your catalog settings.
- `ICEBERG_LOCAL_FILE_IO`: set to `true` when the client and catalog share local warehouse files.

The Iceberg table must have these fields:

- `kafka_partition`: integer
- `kafka_offset`: long
- `value`: nullable string

For local development, set `ICEBERG_LOCAL_FILE_IO=true` when the client and
catalog server can read the same warehouse files. This lets the client use the
server's local file paths. For remote catalogs, configure a storage adapter
that can access the warehouse.

```ts
import { KafkaClient } from 'kafka-platform/client';
import { RestCatalog } from 'iceberg-typescript/rest';
import {
  IcebergSinkAdapter,
  KafkaLakehouseSink,
  runKafkaClientSink,
} from 'lakehouse-kafka';

const decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });

function decodeValue(value: unknown) {
  if (value === null) return null;
  if (typeof value === 'string') return value;
  if (value instanceof Uint8Array) return decoder.decode(value);
  throw new TypeError('Expected a Kafka value as bytes, a string, or null');
}

const topic = 'orders';
const groupId = 'orders-sink';
const kafka = new KafkaClient({
  clientId: 'orders-sink',
  brokers: process.env.KAFKA_BROKERS!.split(','),
});
const catalog = await RestCatalog.connect(process.env.ICEBERG_REST_URL!, {
  token: process.env.ICEBERG_REST_TOKEN!,
  warehouse: process.env.ICEBERG_WAREHOUSE!,
  allowLocalFileIO: process.env.ICEBERG_LOCAL_FILE_IO === 'true',
});

const source = {
  topic,
  groupId,
  topicIdentity: process.env.KAFKA_TOPIC_IDENTITY!,
};

const iceberg = new IcebergSinkAdapter(
  catalog,
  { namespace: ['bronze'], name: 'orders' },
  source,
);
const sink = new KafkaLakehouseSink(source, [{
  adapter: iceberg,
  mapRecord: (record) => ({
    kafka_partition: record.partition,
    kafka_offset: BigInt(record.offset),
    value: decodeValue(record.value),
  }),
}], { writerEpoch: 1n });

const stop = new AbortController();
process.once('SIGINT', () => stop.abort());
process.once('SIGTERM', () => stop.abort());

try {
  await runKafkaClientSink(kafka, sink, {
    signal: stop.signal,
    maxBatchWaitMs: 1_000,
    onProgress: () => console.info('Committed a batch'),
    consumerOptions: { isolationLevel: 'read_committed' },
  });
} finally {
  kafka.disconnect();
}
```

This mapping keeps tombstones as `null`, empty values as `''` and every
character of a UTF-8 value, including a leading U+FEFF. The decoder is
shared across records. With `fatal: true`, malformed text stops the mapping
before that batch can advance its offsets.

The Kafka Platform runner sizes its default poll to `maxBufferedRecords`
(5,000 by default), up to 20,000 records. Set
`consumerOptions.maxPollRecords` to choose a different poll size. Larger polls
can reduce the number of lakehouse commits during a backlog.

The example uses [`RestCatalog.connect` from `iceberg-typescript`][rest-catalog-guide].
The sink also accepts a `SQLiteCatalog` opened through
`iceberg-typescript/catalog-sql`. Pass the catalog directly to
`new IcebergSinkAdapter(catalog, identifier, source)` to commit rows and
checkpoints in one local catalog transaction. Catalogs implementing
`IcebergCatalogLike` can use the REST transaction interface.

`runKafkaClientSink` creates a consumer for the sink's configured group, turns
off Kafka auto-commit, and closes that consumer when the signal aborts. The
shared `KafkaClient` stays available for other application work. To use KafkaJS,
create a KafkaJS consumer and pass it to `runKafkaJsSink` instead.

### Commit multiple Iceberg tables together

Use `KafkaLakehouseSink.atomicIceberg` when readers should see related updates
together. For example, write every order to one table and keep an audit trail
of tombstones in another. Both tables must belong to the same catalog and
support multi-table transactions.

Reuse `source`, `catalog`, and `decodeValue` from the quick start. Create
`bronze.order_deletes` with `kafka_partition` and `kafka_offset` columns.

```ts
const atomicSink = KafkaLakehouseSink.atomicIceberg(source, catalog, [
  {
    name: 'orders',
    identifier: { namespace: ['bronze'], name: 'orders' },
    mapRecord: (record) => ({
      kafka_partition: record.partition,
      kafka_offset: BigInt(record.offset),
      value: decodeValue(record.value),
    }),
  },
  {
    name: 'deletes',
    identifier: { namespace: ['bronze'], name: 'order_deletes' },
    mapRecord: (record) => record.value === null
      ? { kafka_partition: record.partition, kafka_offset: BigInt(record.offset) }
      : undefined,
  },
], { writerEpoch: 1n, conflictRetries: 4 });
```

Pass `atomicSink` to either runner in place of `sink`. Each batch publishes
the rows and both table checkpoints in one catalog transaction. The Kafka
group offset advances afterward. See [atomic writes and recovery](docs/configuration.md#atomic-iceberg-writes).

### Add Delta Lake

Open a Delta table and create a `DeltaSinkAdapter` for it. Add it to the sink
list. Its `mapRecord` function must turn each Kafka record into a Delta row.

For a complete local Kafka, Iceberg, and Delta walkthrough, see the
[local workflow](docs/local-workflow.md). It also shows the shared-filesystem
setting for a local REST catalog.

The adapter remembers the first Delta `metadata.id` it sees. If a refresh or
append returns a different table ID or loses that ID, the runner stops with
`TABLE_REPLACED` and keeps the Kafka group offset in place. Verify the table
and its saved offsets before restarting. For an intentional replacement,
open the new table, create a fresh adapter and choose the earliest Kafka
offset needed to rebuild each partition.

## Configure the consumer

For a new partition, the runner starts at the earliest retained record by
default. Set `initialOffsets: new Map([[0, 4n]])` to start partition 0 at
offset 4. If Kafka still fetches from offset 0 after the seek, the runner
stops with `BROKER_OFFSET_BEHIND` before writing or committing that batch.

For a time window, use `initialOffset: 'by_duration:PT15M'` with the
[timestamp and bounds lookups](docs/configuration.md#choose-where-reading-starts).
The runner keeps the same cutoff time across rebalances. After an approved
topic reset, it looks up offsets again for the new topic identity.

## Read a partially confirmed batch

`destinationRetry: { maxRetries: 2 }` allows one initial attempt and up to
two retries for a transient destination error. Suppose Iceberg confirms
the batch while Delta remains offline. On exhaustion, inspect the
`SinkFanoutError` before deciding what to replay.

```js
function pendingSinks(error) {
  return [...error.statuses.values()]
    .filter((status) => !status.confirmed)
    .map((status) => status.sink);
}
```

In this example only Delta is pending. Keep the source offset at the last
position confirmed by both sinks. On replay, use the persisted checkpoints
to identify the rows each sink still needs.

An Iceberg adapter remembers confirmed offsets and cherry-picked ranges
across batches, including atomic writes. A rollback that removes any of
that progress raises `OFFSET_REGRESSION`, even on an idle partition. Both
Iceberg and Delta also check progress between mapping and writing.
The runner pauses for review and keeps the Kafka group offset in place.
Verify the restored tables, create fresh adapters and replay from the
earliest missing offset in each partition.

If Iceberg reports `COMMIT_STATE_UNKNOWN`, the sink checks whether the table
checkpoint covers the batch. If verification also reports an error, the
sink status preserves the original commit error. The runner leaves the group offset unchanged and
skips both automatic retries and `onPoisonBatch`. Check the table checkpoint
before restarting.

## Read progress after a batch

Switch on `progress.state`. A `confirmed` sink always has a durable `checkpoint`. A `pending` sink is waiting for another step to succeed. A `failed` sink includes the original `error`. Use `safeOffsets` for source commits once the whole batch succeeds.

## Documentation

For Avro, JSON Schema, and Protobuf records, see
[Schema Registry decoding](docs/schema-registry.md).
To keep an audit log and serve current values by key, [write both Paimon tables](docs/paimon.md).

Generate the public TypeScript API reference with `npm run docs:api`. CI
uploads the HTML as the `api-reference` artifact.

## Checks

```sh
npm test
npm run test:integration:kafka
npm run test:integration:catalog
npm run test:integration:sqlite
npm run test:integration:published
```

`npm run lint` and the `npm test` suite run on every push and pull request.
The Kafka, catalog, and published-consumer integrations run from the manual
**Integration tests** workflow in GitHub Actions. You can also run them locally
with the commands above.

The catalog integration needs built sibling checkouts of `iceberg-typescript`,
`iceberg-sql`, `iceberg-catalog`, and `delta-typescript` (the checkout folder is
named `delta-typescript`). The SQLite integration uses the installed
`iceberg-typescript` peer. Set `ICEBERG_SQLITE_MODULE` to a file URL to use a
built local `dist/entrypoints/sql.js` instead. The Kafka and published-consumer
integrations create a temporary topic, write records to lakehouse tables, and check the saved data
and group offsets. Set `KAFKA_BROKERS` to a broker that permits temporary topic
creation and deletion.

## Narrow caught errors

Import `isKafkaLakehouseError` from `lakehouse-kafka` or
`lakehouse-kafka/errors` to narrow a caught value.
`isKafkaLakehouseError(error, 'OFFSET_RETENTION_GAP')` checks the class and
the exact `code`. Pass several values to handle a group, or just the error to
match the whole class. Use `getSinkErrorCode` for errors from another bundle.

## Development

Build and check the package from a local checkout.

```sh
npm install
npm run build
npm run typecheck
npm test
```

### Check a destination retry

The retry fixtures distinguish temporary failures from uncertain commit
outcomes. For fanout, they track which destination still needs delivery after
a partial success.

```sh
npm run build
node --test test/destination-retry.test.mjs
```

[rest-catalog-guide]: https://github.com/Lakehouse-Typescript/iceberg-typescript/blob/main/docs/cli.md#attach-a-rest-catalog
