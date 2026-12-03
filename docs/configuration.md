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
| `fetchOffsetBounds` | Connect a Kafka Admin client so the runner can check saved progress against the offsets Kafka still keeps. |

## Choose when to write a batch

| Setting | Meaning |
| --- | --- |
| `maxBatchWaitMs` | Maximum time to wait before writing a batch. The default is 60 seconds. A lower value writes sooner and creates commits more often. |
| `maxBufferedRecords` | Target number of buffered records. The default is 5,000; one Kafka batch can be larger. |
| `onProgress`, `onAssignment`, `onError` | Receive progress, partition assignment, and error updates. Callback errors go to `onError`. |
| `onPoisonBatch` | Called when mapping or writing a batch fails. Save the batch to a dead-letter store (a place to keep failed records), then return `'skip'`; return `'retry'` to try it again. A skipped batch advances every sink. Other sinks skip rows they already saved. |

The runner sends heartbeats while it writes. To check offsets against Kafka,
pass `fetchOffsetBounds: kafkaJsOffsetBounds(admin)` and connect the Admin
client first. Delta Lake writes one transaction marker per partition in each
batch, so a longer batch wait also reduces the number of Delta commits.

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
so removing old table versions keeps source progress. Leave
`delta.setTransactionRetentionDuration` unset so Delta Lake keeps the markers
needed to recover partitions with no new records.

## Stop the consumer

Pass an `AbortSignal` to a KafkaJS consumer. When the signal fires, the runner
stops and disconnects the consumer.
