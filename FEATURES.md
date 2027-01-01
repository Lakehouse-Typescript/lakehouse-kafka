# Lakehouse Kafka features

[Project overview](README.md) · [Quick start](README.md#quick-start-iceberg) · [Guide](GUIDE.md)

## Consume records

- Connect a Kafka Platform or KafkaJS consumer to an Iceberg table, a Delta table or both.
- Map source records into the row shape required by each destination.
- Share one [Schema Registry decode](docs/schema-registry.md) across destinations and select a fixed reader version.

## Save progress with data

- Commit Iceberg checkpoints alongside the rows and store Delta positions in transaction markers.
- [Write Paimon append and primary-key tables](docs/paimon.md) and resume after filtering and compaction.
- [Keep a current order in embedded Cassandra](docs/cassandra.md) with ordered upserts and checkpoints in one journal frame.
- [Publish multiple Iceberg tables and their checkpoints in one catalog transaction](GUIDE.md#commit-multiple-iceberg-tables-together).
- Advance the consumer group offset once all selected tables confirm their writes.

## Recover a partial batch

- Inspect confirmed, pending and failed sinks and compare lag by partition.
- Resume from each table’s saved position so completed writes stay intact.

[Quick start: Iceberg](README.md#quick-start-iceberg) · [Read a partially confirmed batch](GUIDE.md#read-a-partially-confirmed-batch) · [Read progress after a batch](GUIDE.md#read-progress-after-a-batch) · [Local workflow](docs/local-workflow.md)
