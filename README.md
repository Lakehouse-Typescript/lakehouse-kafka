# lakehouse-kafka-ts

Send Kafka records to Iceberg or Delta Lake. Each sink saves its rows and the
next Kafka offsets together. Kafka offsets advance only after all sinks save
the batch.

## Install

Use Node.js 22.15 or later.

```sh
npm install lakehouse-kafka-ts kafkajs
npm install iceberg-typescript # for Iceberg
npm install delta-lake-ts      # for Delta Lake
```

Create the target table before starting the consumer. Mapped row fields must
match its schema.

## Quick start with Iceberg

This example reads the `orders` topic and writes to an existing Iceberg table.
Set these values first: `KAFKA_BROKERS`, `KAFKA_TOPIC_IDENTITY`,
`ICEBERG_REST_URL`, `ICEBERG_REST_TOKEN`, and `ICEBERG_WAREHOUSE`.

```ts
import { Kafka } from 'kafkajs';
import { RestCatalog } from 'iceberg-typescript/rest';
import {
  IcebergSinkAdapter,
  KafkaLakehouseSink,
  runKafkaJsSink,
} from 'lakehouse-kafka-ts';

function decodeValue(value: unknown) {
  if (value === null) return null;
  if (typeof value === 'string') return value;
  return new TextDecoder().decode(value as Uint8Array);
}

const topic = 'orders';
const groupId = 'orders-sink';
const kafka = new Kafka({
  clientId: 'orders-sink',
  brokers: process.env.KAFKA_BROKERS!.split(','),
});
// Read committed records from transactional topics.
const consumer = kafka.consumer({ groupId, readUncommitted: false });
const catalog = await RestCatalog.connect(process.env.ICEBERG_REST_URL!, {
  token: process.env.ICEBERG_REST_TOKEN!,
  warehouse: process.env.ICEBERG_WAREHOUSE!,
});

const source = {
  topic,
  groupId,
  // Keep this value while the topic exists. Change it if the topic is recreated.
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

await runKafkaJsSink(consumer, sink, { signal: stop.signal });
```

The table needs `kafka_partition`, `kafka_offset`, and `value` columns. Make
`value` nullable. See the
[`iceberg-typescript` REST catalog guide][rest-catalog-guide] for catalog setup.

To also write to Delta Lake, create a `DeltaSinkAdapter` with an open Delta table. Add it to the sink list with a mapper for that table.

## Recovery

- Iceberg saves offsets in the same snapshot as the rows. Delta saves offsets in transaction markers.
- Kafka offsets advance after all sinks save a batch. If a sink fails, the next run replays from the lowest saved offset. Sinks skip records already saved.
- `groupId` controls Kafka group membership. `sourceId` identifies the saved
  checkpoint and defaults to the topic name. Changing `groupId` keeps the same
  checkpoint. Use a different `sourceId` for a separate pipeline on the same
  topic. After upgrading, run once with the old group ID before changing it.
- Change `topicIdentity` if a topic is deleted and recreated. To accept the new identity, pass an `acceptTopicReset` callback to each adapter.
- Increase `writerEpoch` when a new process takes ownership. This stops an older process from writing afterward.
- For a table with rows but no Kafka checkpoint, set
  `initialization: 'allow-existing'` in each adapter's options. It starts at
  the configured `initialOffset`.
- Keep Delta transaction markers by leaving `delta.setTransactionRetentionDuration` unset.

## Starting position and batching

Partitions without a checkpoint start at `earliest` by default. Set
`initialOffset: 'latest'` to start new partitions at the broker's latest
position. Use `initialOffsets` for exact positions. To check Kafka retention,
connect a KafkaJS Admin client and pass
`fetchOffsetBounds: kafkaJsOffsetBounds(admin)`.

The runner flushes after 1 second or 5,000 records. One Kafka batch can exceed
5,000 records. A shorter `maxBatchWaitMs` writes sooner and creates commits
more often. Heartbeats continue during sink writes. Use `onProgress`,
`onAssignment`, and `onError` to observe progress and errors.

For a KafkaJS consumer, pass an `AbortSignal`. When it fires, the runner stops and disconnects the consumer.

## Checks

```sh
npm test
npm run test:integration:catalog
```

The catalog integration needs the sibling `iceberg-typescript`, `iceberg-sql`,
`iceberg-catalog`, and `delta-lake-ts` repositories built. The optional
`npm run test:integration:kafka` checks broker metadata. Set `KAFKA_BROKERS`
and `KAFKA_TOPIC` first.

[rest-catalog-guide]: https://github.com/Lakehouse-Typescript/iceberg-typescript/blob/main/docs/cli.md#attach-a-rest-catalog
