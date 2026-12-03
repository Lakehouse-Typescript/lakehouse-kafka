# lakehouse-kafka-ts

TypeScript Kafka sinks for Iceberg and Delta Lake. KafkaJS feeds one source into independent lakehouse writers, with each sink storing its own recovery checkpoint alongside its data.

## Install

```sh
npm install lakehouse-kafka-ts kafkajs
```

Add `iceberg-typescript`, `delta-lake-ts`, or both for the sink adapters in your application. The KafkaJS runner accepts the consumer through a small structural interface, so the package can also be exercised with deterministic consumer doubles.

## Create a sink

```ts
import { KafkaLakehouseSink, IcebergSinkAdapter, runKafkaJsSink } from 'lakehouse-kafka-ts';

const source = {
  topic: 'orders',
  groupId: 'orders-bronze-v1',
  // Supply a provisioned incarnation token that changes when the topic is
  // deleted and recreated.
  topicIdentity: async () => readProvisionedTopicIdentity('orders'),
};

const iceberg = new IcebergSinkAdapter(
  restCatalog,
  { namespace: ['bronze'], name: 'orders' },
  source,
);

const sink = new KafkaLakehouseSink(source, [{
  adapter: iceberg,
  mapRecord: (record, resolvedSource) => {
    const order = record.value === null
      ? null
      : JSON.parse(typeof record.value === 'string'
        ? record.value
        : new TextDecoder().decode(record.value as Uint8Array));
    return {
      topic_identity: resolvedSource.topicIdentity,
      kafka_partition: record.partition,
      kafka_offset: BigInt(record.offset),
      order,
    };
  },
}], { writerEpoch: 1n });

const shutdown = new AbortController();
process.once('SIGINT', () => shutdown.abort());
process.once('SIGTERM', () => shutdown.abort());
await runKafkaJsSink(consumer, sink, {
  fromBeginning: true,
  signal: shutdown.signal,
});
```

For two outputs, pass both adapters to `KafkaLakehouseSink`:

```ts
const sink = new KafkaLakehouseSink(source, [
  { adapter: iceberg, mapRecord: mapOrderForIceberg },
  { adapter: delta, mapRecord: mapOrderForDelta },
], { writerEpoch: 7n });
```

Give adapters distinct names when sending one topic to multiple tables in the same format:

```ts
const bronze = new IcebergSinkAdapter(catalog, bronzeTable, source, {
  name: 'iceberg-bronze',
});
const silver = new IcebergSinkAdapter(catalog, silverTable, source, {
  name: 'iceberg-silver',
});

const sink = new KafkaLakehouseSink(source, [
  { adapter: bronze, mapRecord: mapOrderForBronze },
  { adapter: silver, mapRecord: mapOrderForSilver },
], { writerEpoch: 7n });
```

Each adapter commits independently. The Kafka consumer group advances after both checkpoints cover the delivered batch. If a sink needs recovery, replay starts from the lowest durable checkpoint and each adapter filters offsets it has already stored.

## Recovery model

- Iceberg writes rows and a complete per-partition next-offset map into the same snapshot summary. Recovery walks the selected branch's snapshot ancestry and carries its checkpoint across maintenance snapshots.
- Delta writes each partition with a transaction app ID and the next Kafka offset as the transaction version. Active transaction markers are read through `DeltaTable.transactionVersions(prefix)` and are committed atomically with the rows.
- Kafka group offsets are a cache. On assignment, the runner seeks back to the lowest sink checkpoint and commits the group offset only after all sinks confirm the batch.
- Topic identity is explicit. A changed identity requires approval through `acceptTopicReset(previous, current)`. The new incarnation starts at the runner's configured initial offset and retains the prior table rows.
- `writerEpoch` is a caller-supplied fencing token. Increase it when ownership changes; sinks fence writers from older epochs.
- Configure broker retention to cover the checkpointed source range. Pass `fetchOffsetBounds` (for example, `kafkaJsOffsetBounds(admin)`) to validate the retained range and current end offset against sink checkpoints.
- New tables start in `empty-table` mode. Set `initialization: 'allow-existing'` when beginning the source against existing data is intentional; the runner's `initialOffset` selects the starting position.

## Initial offsets

For a new source, `initialOffset` selects `earliest` or `latest` for partitions without durable sink offsets. It defaults to `earliest`. Use `initialOffsets` to set exact per-partition positions:

```ts
await runKafkaJsSink(consumer, sink, {
  signal: shutdown.signal,
  initialOffsets: new Map([[0, 120n], [1, 245n]]),
  fetchOffsetBounds: kafkaJsOffsetBounds(admin),
});
```

The runner uses the broker low watermark for `earliest` and high watermark for `latest` when `fetchOffsetBounds` is provided. `latest` uses this callback when a partition has no durable sink checkpoint, so its starting position is explicit. An exact `initialOffsets` entry takes precedence for that partition. The existing `fromBeginning` option selects the fallback mode when `initialOffset` is omitted.

Kafka offsets can have gaps when a topic is compacted or a producer uses transactions. The runner follows KafkaJS's fetched position and persists the next offset after each delivered record. Configure `fetchOffsetBounds` to compare the durable sink position with the broker's retained range.

## Delta transaction retention

Keep Delta transaction markers available for every source partition by leaving `delta.setTransactionRetentionDuration` unset. The adapter checks the table configuration before checkpoint reads and writes. When existing rows predate the source markers, choose `allow-existing` to start the source at the configured initial offset.

## KafkaJS shape

The runner uses `connect`, `subscribe`, `run` with `eachBatch`, `seek`, `commitOffsets`, and `disconnect` on the injected consumer. Set `autoCommit: false` and `eachBatchAutoResolve: false` as the runner does. KafkaJS uses committed-only reads by default; set `readUncommitted: false` when creating the consumer to make this explicit for transactional topics. Provide topic identity from your provisioning system and offset bounds from a KafkaJS Admin client.

The runner buffers batches from concurrent partitions for up to `maxBatchWaitMs` (100 ms by default) or until `maxBufferedRecords` (5,000 by default) are queued. It writes the combined rows and checkpoints together, then commits the confirmed offsets in one Kafka request. A Kafka batch is queued as a unit, so a single batch can take the buffer above the record threshold. Set `partitionsConsumedConcurrently` to control how many partition batches can join a flush. `offsetBoundsCheckIntervalMs` controls periodic broker range refreshes and defaults to 30 seconds. `sourceIdentityCheckIntervalMs` controls how long a resolved topic identity can be reused between checks; it defaults to 0, which checks each incoming batch. Use `onProgress`, `onAssignment`, and `onError` to connect checkpoint lag, assignment starts, and failures to application metrics and logs.

A KafkaJS `Consumer` call takes an `AbortSignal` to define its lifetime. The runner validates it before connecting, stays active until abort, then stops the consumer, removes its listeners, and disconnects. It propagates non-retriable KafkaJS crashes; retriable crashes follow KafkaJS restarts until shutdown. Injected deterministic consumers use `run()` completion as their lifetime; consumers with `stop()` use the signal lifecycle.

For broker checks, provide `fetchOffsetBounds` using an already connected KafkaJS Admin client:

```ts
import { kafkaJsOffsetBounds } from 'lakehouse-kafka-ts';

await runKafkaJsSink(consumer, sink, {
  signal: shutdown.signal,
  fetchOffsetBounds: kafkaJsOffsetBounds(admin),
});
```

## Checks

`npm test` builds the package and runs deterministic recovery tests. The workspace catalog scenario also exercises the real local SQLite catalog and Delta table with deterministic KafkaJS consumer doubles. Run it when the sibling repositories are checked out and built:

```sh
cd ../iceberg-typescript && npm run build
cd ../iceberg-sql && npm run build
cd ../iceberg-catalog && npm run build
cd ../delta-lake-ts && npm run build
cd ../lakehouse-kafka-ts && npm run test:integration:catalog
```

`npm run test:integration:kafka` is an opt-in, read-only broker metadata check. Set `KAFKA_BROKERS` and `KAFKA_TOPIC`; it reports the topic's partition offset bounds through KafkaJS Admin. The local catalog scenario and broker metadata check provide separate evidence for the lakehouse and Kafka client paths.
