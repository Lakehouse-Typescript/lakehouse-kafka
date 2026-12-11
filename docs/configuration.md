# Consumer configuration

Use these settings to choose where reading starts, how often records are
written, and how a pipeline resumes after a restart.

## Kafka terms

- A **partition** is an ordered part of a Kafka topic.
- An **offset** is a record's position in one partition.
- A **consumer group** lets Kafka share topic partitions among consumers.
- A **sink** writes records to one Iceberg or Delta Lake table.
- A **checkpoint** is the last Kafka position a sink saved with its table data.

## Choose where reading starts

| Setting | Meaning |
| --- | --- |
| `initialOffset` | New partitions start at the earliest record Kafka still keeps. Use `latest` to start at the current end, and pass `fetchOffsetBounds`. |
| `initialOffsets` | Set the exact starting offset for selected partitions. |
| `fetchOffsetBounds` | Check saved progress against the offsets Kafka still keeps. Pass `kafkaJsOffsetBounds(admin)` for KafkaJS or `kafkaPlatformOffsetBounds(kafka.admin)` for Kafka Platform. |

## Choose when to write a batch

| Setting | Meaning |
| --- | --- |
| `maxBatchWaitMs` | Maximum time to wait before writing a batch. The default is 60 seconds. A lower value writes sooner and creates commits more often. |
| `maxBufferedRecords` | Target number of buffered records. The default is 5,000; one Kafka batch can be larger. |
| `onProgress`, `onAssignment`, `onError` | Receive progress, partition assignment, and error updates. Callback errors go to `onError`. |
| `onPoisonBatch` | Called when mapping or writing fails. For mapping failures, `records` contains each failed topic, partition, and offset once; `batchRecords` contains the full pending batch. Save `records` to a dead-letter store, then return `'skip'` to advance past those records in every sink while writing the good rows. Return `'retry'` to try the batch again. For a sink write failure, `records` contains the full pending batch because the failed rows cannot be identified individually. |

The runner flushes when it reaches `maxBufferedRecords` or when
`maxBatchWaitMs` elapses, whichever comes first. The timer starts when the first
Kafka batch is buffered. A Kafka batch can take the record count past the
configured threshold. For a steady input rate of 24 records every 20 seconds,
the 60-second default can combine about 72 records per write when arrivals are
evenly spaced. With a 500 ms wait, batches arriving more than 500 ms apart can
be written separately. Burst-shaped traffic can combine records differently,
so use observed batch sizes and freshness needs to choose the wait.

When a run processes a bounded set of records, it may finish below the record
threshold. Set a shorter wait if that final batch should reach the table sooner:

```ts
await runKafkaJsSink(consumer, sink, { maxBatchWaitMs: 500 });
```

The timer starts when the first Kafka batch is buffered, so this caps the wait
for a sparse batch at about 500 ms. Shorter waits write more often and can
create smaller Iceberg files; longer waits combine more records into each
write.

For Iceberg, each non-empty write can create a table commit and small batches
can leave small data files. Longer waits coalesce more records into each write;
scheduled compaction can combine eligible small files later. The runner also
sends heartbeats while it writes. To check offsets against Kafka, provide
`fetchOffsetBounds`; the KafkaJS adapter includes
`kafkaJsOffsetBounds(admin)`. Delta Lake writes one transaction marker per
partition in each batch, so a longer batch wait also reduces the number of
Delta commits.

## Retry table commits

Iceberg and Delta sink adapters retry concurrent table commit conflicts. Set
`conflictRetries` in the adapter options to choose the number of retries after
the first attempt; the default is `4`. Each retry reloads the latest table
state and checks its durable Kafka checkpoint before writing.

The KafkaJS runner retries group offset commits with exponential backoff, from
250 ms up to 5 seconds. If a Kafka Platform run exits on a consumer error,
start a new run to resume. Both runners use durable table checkpoints as the
recovery position when Kafka has not accepted a group offset commit.

## Keep source settings stable

| Setting | Meaning |
| --- | --- |
| `groupId` | Name of the Kafka consumer group. |
| `sourceId` | Defaults to the topic name. Use a different value for a separate pipeline reading the same topic. Changing `groupId` keeps this checkpoint. |
| `topicIdentity` | Keep this value stable. Change it after recreating the topic, and pass `acceptTopicReset` to approve the reset. |
| `writerEpoch` | Give all consumers in one group the same value. Increase it when a replacement deployment takes over. Kafka assigns partitions; checkpoints let the new owner resume saved work. |
| `initialization: 'allow-existing'` | Start this new stream at the chosen Kafka position even when the table already has rows. |

After an upgrade, run once with the old `groupId` before changing it.
Iceberg checkpoints are saved with each table update and in table metadata,
so removing old table versions keeps source progress. The copy in table
metadata counts only while the update that wrote it is still part of the
branch: after a rollback, or after another branch replaces it, the sink
resumes from the checkpoint of the snapshot the branch now points to and
reprocesses the records that are no longer in the table. A running sink
stops with `TABLE_REPLACED` if its table is dropped and created again under
the same name; restart it to begin a new stream into the new table. Leave
`delta.setTransactionRetentionDuration` unset so Delta Lake keeps the markers
needed to recover partitions with no new records.

For an Iceberg cherry-pick, retain the source snapshot until the destination
publishes its next Kafka checkpoint. The sink uses the source snapshot to
recognize already published offsets and replay any gaps. For partial
promotions, use source snapshots written with exact Kafka offset ranges.

## Stop the consumer

Pass an `AbortSignal` to either runner. When the signal fires, the runner stops
and closes the consumer it owns. `runKafkaClientSink` leaves the shared native
Kafka client open.
