# lakehouse-kafka

Write Kafka records to Iceberg, Delta Lake, or both.

## Data flow

```mermaid
flowchart TD
  K[Kafka records] --> S[All sinks write rows and offsets]
  S -->|All sinks save| C[Save Kafka group offset]
  S -->|A sink fails| R[Next run reads from earliest saved position]
  R --> S
```

A sink writes to one table. Its checkpoint is the saved Kafka position.

**If a sink fails:** Kafka keeps its group offset. The next run starts from the
earliest saved position. Each sink skips records it already wrote.

| Format | Where offsets are saved |
| --- | --- |
| Iceberg | In the same snapshot as the rows. |
| Delta Lake | In transaction markers. |

## Install

Use Node.js 22.15 or later.

```sh
npm install lakehouse-kafka kafkajs
npm install iceberg-typescript # if you use Iceberg
npm install delta-lake      # if you use Delta Lake
```

Create the target table before you start the consumer. The row fields must
match the table schema.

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
import { Kafka } from 'kafkajs';
import { RestCatalog } from 'iceberg-typescript/rest';
import {
  IcebergSinkAdapter,
  KafkaLakehouseSink,
  kafkaJsOffsetBounds,
  runKafkaJsSink,
} from 'lakehouse-kafka';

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
const admin = kafka.admin();
await admin.connect();

// Read committed records from transactional topics.
const consumer = kafka.consumer({ groupId, readUncommitted: false });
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
  await runKafkaJsSink(consumer, sink, {
    signal: stop.signal,
    fetchOffsetBounds: kafkaJsOffsetBounds(admin),
  });
} finally {
  await admin.disconnect();
}
```

The example uses [`RestCatalog.connect` from `iceberg-typescript`][rest-catalog-guide].

### Add Delta Lake

Open a Delta table and create a `DeltaSinkAdapter` for it. Add it to the sink
list. Its `mapRecord` function must turn each Kafka record into a Delta row.

## Settings

### Starting position

| Setting | Meaning |
| --- | --- |
| `initialOffset` | `earliest` by default. Use `latest` for the newest offset on a new partition and pass `fetchOffsetBounds`. |
| `initialOffsets` | Set an exact offset for selected partitions. |
| `fetchOffsetBounds` | Use a connected Admin client to start at retained offsets and check sink progress against Kafka. |

### Batch writes

| Setting | Meaning |
| --- | --- |
| `maxBatchWaitMs` | 60,000 ms by default. Lower values write sooner and create commits more often. |
| `maxBufferedRecords` | 5,000 by default. One Kafka batch can exceed this number. |
| `onProgress`, `onAssignment`, `onError` | Receive progress, assignment, and error updates. Progress callback failures are sent to `onError`. |
| `onPoisonBatch` | Receives the full batch after a mapping or sink write error. Send it to a dead-letter store, then return `'skip'` after that write is durable; return `'retry'` to keep it at its current Kafka position. A skip advances every sink; rows already stored by another sink remain there. |

The runner sends heartbeats while sinks write. For broker checks, pass
`fetchOffsetBounds: kafkaJsOffsetBounds(admin)` and connect `admin` first.
Delta writes one transaction marker per partition in a flush, so the default
batch wait also reduces Delta commit frequency.

### Source and table settings

| Setting | Meaning |
| --- | --- |
| `groupId` | Kafka consumer group. |
| `sourceId` | Defaults to topic name. Use another ID for a separate pipeline on the same topic. Changing `groupId` keeps this checkpoint. |
| Upgrade | After upgrade, run once with the old `groupId` before changing it. |
| `topicIdentity` | Keep stable. Change after topic recreation. Pass `acceptTopicReset` to approve. |
| `writerEpoch` | Share one epoch across consumers in the same group; increase it when a replacement deployment takes ownership. Kafka group assignment controls partition ownership, and sink checkpoints make in-flight replay idempotent across rebalances. |
| Iceberg checkpoint | Stored with each row snapshot and in table metadata, so snapshot expiration preserves source progress. |
| `initialization: 'allow-existing'` | Start a new stream at the configured Kafka position when a table already has data. |
| Delta retention | Leave `delta.setTransactionRetentionDuration` unset. Delta needs markers for partitions with no new records. |

### Stop the consumer

For a KafkaJS consumer, pass an `AbortSignal`. When it fires, the runner stops
and disconnects the consumer.

## Checks

```sh
npm test
npm run test:integration:catalog
```

The catalog integration needs the sibling `iceberg-typescript`, `iceberg-sql`,
`iceberg-catalog`, and `delta-lake-ts` repositories built. The Kafka integration
creates a temporary topic, sends records, runs the consumer, and checks sink
and group offsets. Set `KAFKA_BROKERS` to a broker that permits temporary topic
creation and deletion.

[rest-catalog-guide]: https://github.com/Lakehouse-Typescript/iceberg-typescript/blob/main/docs/cli.md#attach-a-rest-catalog
