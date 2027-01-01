# Consumer configuration

[Project overview](../README.md) · [Quick start](../README.md#quick-start-iceberg) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

[Kafka terms](#kafka-terms) · [Choose where reading starts](#choose-where-reading-starts) · [Choose when to write a batch](#choose-when-to-write-a-batch) · [Atomic Iceberg writes](#atomic-iceberg-writes) · [Read matching Iceberg and Delta events](#read-matching-iceberg-and-delta-events) · [Retry table commits](#retry-table-commits) · [Keep source settings stable](#keep-source-settings-stable) · [Configure Kafka Platform group assignment](#configure-kafka-platform-group-assignment) · [Stop the consumer](#stop-the-consumer)

Use these settings to choose where reading starts, how often records are
written, and how a pipeline resumes after a restart.

## Kafka terms

- A **partition** is an ordered part of a Kafka topic.
- An **offset** is a record's position in one partition.
- A **consumer group** lets Kafka share topic partitions among consumers.
- A **sink** writes records to one Iceberg or Delta Lake table.
- A **checkpoint** stores the next offset to read in each partition with the table data.

## Choose where reading starts

| Setting | Meaning |
| --- | --- |
| `initialOffset` | New partitions start at the earliest retained record by default. Use `latest` to start at the current end, or `by_duration:PT15M` to start at the first record at or after a 15-minute lookback. |
| `initialOffsets` | Set the exact starting offset for selected partitions. |
| `fetchOffsetBounds` | Check saved progress against the offsets Kafka still keeps. Pass `kafkaJsOffsetBounds(admin)` for KafkaJS or `kafkaPlatformOffsetBounds(kafka.admin)` for Kafka Platform. |
| `fetchOffsetsAtTimestamp` | Resolve a duration lookback to partition offsets. Pass `kafkaJsOffsetsAtTimestamp(admin)` for KafkaJS or `kafkaPlatformOffsetsAtTimestamp(kafka.admin)` for `runKafkaSink`; `runKafkaClientSink` reads it from the supplied Kafka Platform client. |

Kafka Platform 0.3 provides the built-in timestamp lookup. KafkaJS provides the
same feature through its admin client.

Custom `fetchOffsetBounds` callbacks should return one entry per partition in
any order. If a partition appears twice, the runner raises `INVALID_ARGUMENT`
before using those bounds to seek or write records.

Use days, hours, minutes, or seconds in a duration; fractional seconds are
supported. The runner calculates the timestamp once, so partitions assigned
later use the same lookback point. After a topic identity change, it resolves
the timestamp against the new topic, including partitions that previously
started at the end of the log.

The Kafka Platform consumer, KafkaJS consumer, and Iceberg and Delta sinks are
independent adapters. Install one consumer and one sink to run a single-format
pipeline. Add the second sink only when the same records should be written to
both formats. Iceberg SQL and Catalog are useful for queries and REST catalog
service, and the lakehouse writer connects through the Iceberg client API.

Timestamp lookbacks initialize partitions when both the sink checkpoint and
the explicit `initialOffsets` entry are absent. Saved checkpoints and explicit starting
offsets keep their established precedence. When the lookback is later than all
records in a partition, `fetchOffsetBounds` supplies that partition's current
end offset.

If any sink still needs a checkpoint for a partition, the runner checks the fetch
position against the earliest position needed across sinks. A fetch below
that position triggers a seek. If Kafka still fetches from an earlier offset
after the seek, the runner raises `BROKER_OFFSET_BEHIND` before mapping any
records or committing the batch.

```ts
await runKafkaClientSink(kafka, sink, {
  initialOffset: 'by_duration:PT15M',
  fetchOffsetBounds: kafkaPlatformOffsetBounds(kafka.admin),
});
```

For KafkaJS, pass both timestamp and bounds lookups from its admin client:

```ts
await runKafkaJsSink(consumer, sink, {
  initialOffset: 'by_duration:PT15M',
  fetchOffsetsAtTimestamp: kafkaJsOffsetsAtTimestamp(admin),
  fetchOffsetBounds: kafkaJsOffsetBounds(admin),
});
```

## Choose when to write a batch

| Setting | Meaning |
| --- | --- |
| `maxBatchWaitMs` | Maximum time to wait before writing a batch. The default is 1,000 ms. A lower value writes sooner and creates commits more often. |
| `maxBufferedRecords` | Target number of buffered records. The default is 5,000; one Kafka batch can be larger. |
| `mappingConcurrency` | Maximum simultaneous record mappings across sinks. Set it in `KafkaLakehouseSink` options. The default is 64. |
| `destinationRetry` | Retry temporary destination failures with exponential backoff. Retries continue until shutdown by default; set `maxRetries` to limit them. |
| `onProgress`, `onAssignment`, `onRetry`, `onError` | Receive progress, partition assignment, retry, and error updates. Callback errors go to `onError`. |
| `onPoisonBatch` | Called when mapping or writing fails. For mapping failures, `records` contains each failed topic, partition, and offset once; `batchRecords` contains the full pending batch. Save `records` to a dead-letter store, then return `'skip'` to advance past those records in every sink while writing the good rows. Return `'retry'` to try the batch again. For a sink write error, `records` contains the full pending batch because the sink reports its result at batch granularity. |

The runner flushes when it reaches `maxBufferedRecords` or when
`maxBatchWaitMs` elapses, whichever comes first. The timer starts when the first
Kafka batch is buffered. A Kafka batch can take the record count past the
configured threshold. With a 500 ms wait, batches arriving more than 500 ms
apart can be written separately. Use observed batch sizes and freshness
needs to choose the wait.

With Kafka Platform, `runKafkaClientSink` also flushes as soon as every
partition in the current concurrent group has queued its records or finished.
The client waits for those writes before delivering another group, so the
batch is complete at that point. KafkaJS continues to use the size and time limits.

When a run processes a bounded set of records, it may finish below the record
threshold. Set a shorter wait if that final batch should reach the table sooner:

```ts
await runKafkaJsSink(consumer, sink, { maxBatchWaitMs: 500 });
```

Use `onProgress` to log or publish a signal after each batch has been saved:

```ts
await runKafkaJsSink(consumer, sink, {
  maxBatchWaitMs: 500,
  onProgress: () => console.info('Saved a batch to the lakehouse'),
});
```

Temporary destination failures are retried with exponential backoff, starting
at 500 ms and capped at 30 seconds. By default, retries continue until the
consumer stops or loses its partition assignment. Set `maxRetries` to bound the
number of retries, or set it to `0` to disable automatic retries. Use
`shouldRetry` when a custom adapter has its own transient error type, and use
`onRetry` to report retry attempts:

```ts
await runKafkaJsSink(consumer, sink, {
  destinationRetry: {
    initialBackoffMs: 500,
    maxBackoffMs: 30_000,
    maxRetries: 12,
  },
  onRetry: ({ retry, delayMs }) => {
    console.warn(`Destination retry ${retry} in ${delayMs} ms`);
  },
});
```

Each retry uses the partitions the consumer still owns and the checkpoints
already confirmed by each destination. After the final heartbeat, the runner
checks ownership again before advancing group offsets. A new assignment
loads fresh checkpoints, even when the same consumer keeps a partition.

The runner stops on cancellation, missing checkpoint history, an unsafe
retention setting or an unconfirmed table commit. These failures bypass
`onPoisonBatch` and custom `shouldRetry` callbacks. The Kafka group keeps its
previous offset. Check each table's durable checkpoint before restarting.
If a table saved the rows before the response was lost, replay skips those rows.

Use `onPoisonBatch` for malformed records and write errors with a known outcome.
Custom adapters should return a specific transient error for a retryable
failure. Reserve `SINK_COMMIT_FAILED` for a commit whose status is uncertain.
For a `SinkFanoutError`, the runner checks the failures of the individual
destinations.

Use `getSinkErrorCode` from `lakehouse-kafka/errors` to read a typed sink
code across package boundaries.

The timer starts when the first Kafka batch is buffered, so this caps the wait
for a sparse batch at about 500 ms. Shorter waits write more often and can
create smaller Iceberg files; longer waits combine more records into each
write.

For Iceberg, each non-empty write can create a table commit and small batches
can leave small data files. Longer waits coalesce more records into each write;
scheduled compaction can combine eligible small files later. The runner sends
heartbeats while records are buffered and while it writes. To check offsets
against Kafka, provide `fetchOffsetBounds`; the KafkaJS adapter includes
`kafkaJsOffsetBounds(admin)`. Delta Lake writes one transaction marker per
partition in each batch, so a longer batch wait also reduces the number of
Delta commits.

## Atomic Iceberg writes

The regular `KafkaLakehouseSink` constructor commits destinations independently.
Choose [`KafkaLakehouseSink.atomicIceberg`](../GUIDE.md#commit-multiple-iceberg-tables-together)
to publish multiple Iceberg tables in a single catalog transaction. It returns
a sink that works with `runKafkaClientSink`, `runKafkaJsSink`, and `processBatch`.

- Pass one transactional catalog, such as `SQLiteCatalog` or a `RestCatalog`
  whose server advertises `POST /v1/{prefix}/transactions/commit`. The batch requires an atomic multi-table commit. A catalog lacking this
  capability rejects the batch before any individual writes. Use the regular constructor for Delta or mixed catalogs.
- Declare at least two distinct tables. Give each a unique progress `name`,
  a table `identifier`, and a `mapRecord` function. Each table can use its own
  `branch`, `initialization`, and `acceptTopicReset` settings. A table can
  appear only once, including when targeting different branches.
- Returning `undefined` filters a row for that table only. Even a table that
  filters every record saves its checkpoint. For mapping errors,
  `onPoisonBatch` can quarantine a record across all tables. Transaction errors
  always stop the batch, independently of the callback’s return value.
- Set `conflictRetries` on the group. Each retry (four by default) opens a fresh
  transaction and checks every table's checkpoint and writer epoch. A writer
  that already saved some records prevents those records from being appended
  twice. The runner's `destinationRetry` setting still applies to temporary
  failures after the transaction retries run out.

The catalog commits all staged table changes together. Kafka group offset
commits are a separate step. If a process stops between those steps, restart
with the same source identity and tables. The runner resumes from durable
table checkpoints. After an unknown commit result the sink reports success
only if it can verify every table covers the batch. In this case it reports
zero newly inserted rows because the original row counts are uncertain.
Otherwise it raises `SinkFanoutError` and leaves the group offset unchanged.

Set `verificationTimeoutMs` on `IcebergSinkAdapter` or in the options to
`KafkaLakehouseSink.atomicIceberg` to bound receipt and checkpoint checks.
The default is 5,000 ms, starting at the first verification read. Each atomic
group shares one deadline. Use a REST catalog supporting `verificationSignal`
to include its internal retries. Other catalogs control their own transaction
duration. After `COMMIT_STATE_UNKNOWN`, restore catalog access and read the
durable checkpoints before resuming.

## Read matching Iceberg and Delta events

Use `consistentRead` for two append-only event tables that store the same
source's topic identity, partition and offset. Read the pinned versions and
apply the exclusive per-partition cutoff before computing balances.

```ts
import { consistentRead } from 'lakehouse-kafka';

const point = await consistentRead(icebergAdapter, deltaAdapter);
const orders = await catalog.loadTable(identifier);
const events = await deltaTable.atVersion(point.deltaVersion);
if (orders.metadata['table-uuid'] !== point.icebergTableUuid ||
    events.metadata.id !== point.deltaTableId) throw new Error('Refresh the read point');
const visible = (row) => point.includes({
  topicIdentity: row.topic_id, partition: row.kafka_partition, offset: row.kafka_offset,
});
const icebergRows = (await Array.fromAsync(orders.scan({ snapshotId: point.icebergSnapshotId }))).filter(visible);
const deltaRows = (await events.read()).filter(visible);
```

Each partition advances as both sinks confirm it. A partition present in
just one table has cutoff zero. Retain the selected snapshots through the
read. For materialized balances, apply this filter to the source events
and then aggregate them.

## Retry table commits

Iceberg and Delta sink adapters retry concurrent table commit conflicts. Set
`conflictRetries` in the adapter options to choose the number of retries after
the first attempt; the default is `4`. Each retry reloads the latest table
state and checks its durable Kafka checkpoint before writing.

The KafkaJS runner retries group offset commits with exponential backoff, from
250 ms up to 5 seconds. If a Kafka Platform run exits on a consumer error,
start a new run to resume. Both runners use durable table checkpoints as the
recovery position when a Kafka group offset commit is still pending or fails.

Kafka can wait for the previous consumer's session to expire after a crash.
To tune recovery time with Kafka Platform, pass
`consumerOptions: { sessionTimeoutMs: 10000, heartbeatIntervalMs: 3000 }` to
`runKafkaClientSink`. For KafkaJS, set `sessionTimeout` and
`heartbeatInterval` when creating the consumer. Choose values within the
broker's session timeout limits and leave room for normal processing delays.

## Keep source settings stable

| Setting | Meaning |
| --- | --- |
| `groupId` | Name of the Kafka consumer group. |
| `sourceId` | Defaults to the topic name. Use a different value for a separate pipeline reading the same topic. Changing `groupId` keeps this checkpoint. |
| `topicIdentity` | Keep this value stable. Change it after recreating the topic, and pass `acceptTopicReset` to approve the reset. |
| `writerEpoch` | Give all consumers in one group the same value. Increase it when a replacement deployment takes over. Kafka assigns partitions; checkpoints let the new owner resume saved work. |
| `initialization: 'allow-existing'` | Start this new stream at the chosen Kafka position even when the table already has rows. |

### Direct batches

Give each partition one active owner. A direct `processBatch` call reserves its
partitions until completion. Other partitions can progress independently.
On `PARTITION_BUSY`, wait for the active call to settle and retry from the
confirmed position. An optional `signal` cancels mapping. Once publication
begins, await its outcome.

Direct calls cover every offset from the saved next offset (initially zero)
through the batch maximum. Records can arrive in any order within a batch.
On `OFFSET_GAP`, supply the missing range first. For a compacted topic or a
nonzero starting position, pass the broker cursor from **before** the fetch.
For example, after seeking partition 0 to offset 42, use
`sink.processBatch(records, { readFrom: new Map([[0, 42n]]) })`.
This certifies that the batch includes every available record from that cursor.
Use the saved position or an earlier cursor for subsequent fetches. Both Kafka
runners handle sparse offsets automatically.

When calling `processBatch(records, { checkpoints })` directly, keep the cache
for one source and its destination tables. The sink reuses offsets that match
the destination name and current topic identity. It loads missing or mismatched
entries from the destination before mapping rows. For a recreated topic,
each destination holding the previous identity must approve the reset through
`acceptTopicReset`. A `TOPIC_RECREATED` error leaves the group offset in place
for review.

Iceberg and Delta reload the table checkpoint when cached offsets cover an
entire partition in a batch. Custom adapters can opt in with
`revalidateOnReplay: true`. Iceberg adapters and Delta adapters with a table
ID remember confirmed offsets for each source and topic identity.
Iceberg also tracks cherry-picked ranges until the contiguous checkpoint
covers them. If a restored table loses any of that progress, the live adapter
raises `OFFSET_REGRESSION`. This check covers every partition, even when the
next batch touches only one of them.
If a newer writer takes over during mapping, the older writer stops with
`WRITER_FENCED` before quarantine or retry. A live Iceberg adapter or a Delta
adapter with a table ID also rejects a restored checkpoint with a lower
writer epoch, even if all offsets match. Iceberg, Delta, Cassandra and Paimon
check the writer epoch used during mapping before writing. Verify the active
deployment and continue with its current epoch.

Custom adapters should set `checkpoint.sink` to their registered name on reads
and writes. A different name raises `CHECKPOINT_SINK_MISMATCH`. Adapters that
omit `topicIdentity` can confirm progress through a fresh destination lookup.
Topic changes, destination mismatches and offset regressions pause delivery
for review, including when reported during mapping or recovery.

After an upgrade, run once with the old `groupId` before changing it.
After a rollback or branch promotion, verify the restored data and create
fresh adapters. Load fresh checkpoints with `await sink.checkpoints()`.
Iceberg reads the latest Kafka checkpoint in the selected branch’s snapshot
history. Replay from that checkpoint to restore records removed by the
branch change. For example, if a rollback keeps offset 0 and removes
offset 1, resume at 1 before sending offset 2.

Retain the latest Kafka snapshot and its descendants through the next sink
commit. New writers also save the snapshot ID in the branch property when
the catalog exposes the staged snapshot. After compaction, the property can
recover an expired checkpoint when its ID matches the missing parent of the
oldest retained snapshot on that branch. After a promotion, keep the source
branch’s checkpoint property even if you remove the branch itself.

On `CHECKPOINT_EXPIRED`, restore the branch history containing the Kafka
checkpoint before resuming. Keep older writers’ checkpoint snapshots until
the upgraded writer commits. Use `initialization: 'allow-existing'` to start
a new stream on existing data. With partial history, a checkpoint property
on any branch identifies an existing stream, including after branch removal.
Give an independent pipeline its own `sourceId`.

A running sink stops with `TABLE_REPLACED` if its table is dropped and created
again under the same name. Restart it to begin a new stream into the new table. Leave
`delta.setTransactionRetentionDuration` unset so Delta Lake keeps the markers
needed to recover idle partitions.

### Pin a Delta destination across restarts

When provisioning the table, save its `metadata.id` in the job configuration.
Pass that saved value to each new adapter so a restart checks the destination
before reading its transaction markers.

```ts
const expectedTableId = process.env.ORDERS_DELTA_TABLE_ID;
if (!expectedTableId) throw new Error('Set ORDERS_DELTA_TABLE_ID to the saved table ID');
const adapter = new DeltaSinkAdapter(deltaTable, source, { expectedTableId });
```

The constructor, each refresh and each append result must carry the exact ID.
A changed or missing ID raises `TABLE_REPLACED` for review. For an intentional
replacement, verify the new table and its starting offsets, then update the
saved ID and create a fresh adapter. By default, each adapter remembers the
first ID it sees for its own lifetime. Older clients that omit the ID can
continue using the default.

Delta `restore(version)` rewinds Kafka offsets in the same commit as the
files and preserves the highest writer epoch. A live adapter reports
`OFFSET_REGRESSION` when its observed offsets move back. Restart with a fresh
adapter and replay from the verified checkpoint. Keep the Delta log from
the last verified sink append and retain each restore target through recovery.
The first upgrade checks earlier history for existing Kafka markers. A
missing history range or a restore whose markers disagree with the target
raises `INVALID_CHECKPOINT`. Recover the history or rebuild the destination
from a verified source position before resuming. Custom table adapters
can expose `history` and `atVersion` for these checks.

A backup can retain the same table ID and contain earlier offsets. After
restoring it, start a fresh runner with the restored table and fresh
checkpoints. For direct `processBatch` calls, read `await adapter.checkpoint()`
and replay each partition from its `nextOffsets` entry. Use your configured
starting position for a partition awaiting its first marker. Check that Kafka still
retains those offsets before replaying.

## Configure Kafka Platform group assignment

Pass Kafka Platform consumer settings through `consumerOptions`. Classic groups
accept the ordered `partitionAssignmentStrategies` list; its Kafka 4.4 default
is `['range', 'cooperative-sticky']`. Set only `['cooperative-sticky']` on
every member to keep retained partitions and release only partitions that move.
The sticky assignor keeps valid existing partition ownership where possible
while balancing work after membership changes. The singular
`partitionAssignmentStrategy` option remains available for a one-assignor
configuration. Set `consumerOptions.rackId` with the classic protocol to guide
Range, Sticky, and Cooperative Sticky placement toward matching broker racks.
Range keeps co-partitioned topics aligned while sticky placement balances
work across the group. With `groupProtocol: 'consumer'`, Kafka Platform also
uses `rackId` for broker-side `uniform` and `range` assignment when
`group.consumer.rack.aware.assignment.enable=true` is set on each broker; the
broker setting defaults to `false`. Configure each broker's `broker.rack` to
match member rack IDs. The consumer also sends `rackId` in Fetch v11 and later
and follows broker-preferred read replicas when the broker's rack-aware replica
selector is enabled.

With Kafka Platform versions that support fetch recovery, set
`consumerOptions.fetchRetryTimeoutMs` to limit how long a poll retries a
transient fetch error during a leader election. The default is 30 seconds.
Use `0` to surface the first failure. Destination retries and offset commits
are independent of this setting.

`maxPollIntervalMs` defaults to five minutes and bounds the time between
consumer polls during table writes. Increase it for batches that take longer;
static members pause heartbeats at expiry and Kafka manages their session
gracefully.

`runKafkaClientSink` sets `maxPollRecords` to `maxBufferedRecords` (5,000 by
default), capped at 20,000. Set `consumerOptions.maxPollRecords` to override
the poll size across assigned partitions. Kafka Platform retains additional
records for later polls.

```ts
await runKafkaClientSink(kafka, sink, {
  consumerOptions: {
    groupProtocol: 'classic',
    partitionAssignmentStrategies: ['cooperative-sticky'],
  },
});
```

For an Iceberg cherry-pick, retain the source snapshot until the destination
publishes its next Kafka checkpoint. The sink uses the source snapshot to
recognize already published offsets and replay any gaps. For partial
promotions, use source snapshots written with exact Kafka offset ranges.

## Stop the consumer

Pass an `AbortSignal` to either runner. When the signal fires, the runner stops
and closes the consumer it owns. `runKafkaClientSink` leaves the shared native
Kafka client open.
