# lakehouse-kafka

Kafka sends records through topics. `lakehouse-kafka` reads those records with
`kafka-platform` or KafkaJS and writes them to Iceberg tables, Delta Lake
tables, or both. Each table writer saves the last Kafka position with the rows
it wrote. After a restart, it resumes from that position and skips rows already
saved.

## Data flow

```mermaid
flowchart TD
  K[Kafka records] --> S[Write records to each selected table]
  S -->|Every write succeeds| C[Save the Kafka group offset]
  S -->|A write fails| R[Resume from saved table positions]
  R --> S
```

Each table writer saves a checkpoint: the last Kafka position saved with that
table. The consumer group offset advances after every selected table saves its
rows.

| Table format | Where the last processed position is saved |
| --- | --- |
| Iceberg | In the same table commit as the rows. |
| Delta Lake | In transaction markers saved in the table. |

## Install

Use Node.js 22.15 or later for Iceberg sinks. If you use Delta Lake, use
Node.js 24 or later because `delta-typescript` requires it.

```sh
npm install lakehouse-kafka kafka-platform iceberg-typescript
```

KafkaJS is also available as an optional consumer adapter:

```sh
npm install kafkajs
```

For Delta Lake, also install `delta-typescript`:

```sh
npm install delta-typescript
```

Before you run the example, create a Kafka topic and an Iceberg table. The
table must have columns that match the rows returned by `mapRecord` below.
Return `undefined` from `mapRecord` to filter a record while the sink advances
its Kafka checkpoint.

## Quick start: Iceberg

This example reads the `orders` topic and writes to an existing Iceberg table.

Set these environment variables:

- `KAFKA_BROKERS`: Kafka broker addresses, separated by commas.
- `KAFKA_TOPIC_IDENTITY`: a stable ID for this topic. Change it if you recreate the topic.
- `ICEBERG_REST_URL`, `ICEBERG_REST_TOKEN`, and `ICEBERG_WAREHOUSE`: your catalog settings.

The Iceberg table must have these fields:

- `kafka_partition`: integer
- `kafka_offset`: long
- `value`: nullable string

```ts
import { KafkaClient } from 'kafka-platform/client';
import { RestCatalog } from 'iceberg-typescript/rest';
import {
  IcebergSinkAdapter,
  KafkaLakehouseSink,
  runKafkaClientSink,
} from 'lakehouse-kafka';

function decodeValue(value: unknown) {
  if (value === null) return null;
  if (typeof value === 'string') return value;
  return new TextDecoder().decode(value as Uint8Array);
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
    consumerOptions: { isolationLevel: 'read_committed' },
  });
} finally {
  kafka.disconnect();
}
```

The example uses [`RestCatalog.connect` from `iceberg-typescript`][rest-catalog-guide].

`runKafkaClientSink` creates a consumer for the sink's configured group, turns
off Kafka auto-commit, and closes that consumer when the signal aborts. The
shared `KafkaClient` stays available for other application work. To use KafkaJS,
create a KafkaJS consumer and pass it to `runKafkaJsSink` instead.

### Add Delta Lake

Open a Delta table and create a `DeltaSinkAdapter` for it. Add it to the sink
list. Its `mapRecord` function must turn each Kafka record into a Delta row.

## Configure the consumer

Choose where the consumer starts, how often it writes, and how it resumes after
an error. See the [configuration guide](docs/configuration.md) for each option.

## Documentation

Generate the public TypeScript API reference with `npm run docs:api`. CI
uploads the HTML as the `api-reference` artifact.

## Checks

```sh
npm test
npm run test:integration:catalog
```

The catalog integration needs built sibling checkouts of `iceberg-typescript`,
`iceberg-sql`, `iceberg-catalog`, and `delta-typescript` (the checkout folder is
named `delta-lake-ts`). The Kafka integration
creates a temporary topic, sends records, runs the consumer, and checks sink
and group offsets. Set `KAFKA_BROKERS` to a broker that permits temporary topic
creation and deletion.

[rest-catalog-guide]: https://github.com/Lakehouse-Typescript/iceberg-typescript/blob/main/docs/cli.md#attach-a-rest-catalog
