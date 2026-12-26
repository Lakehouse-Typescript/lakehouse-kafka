# Lakehouse Kafka features

[Quick start](README.md#quick-start-iceberg) · [lakehouse-kafka](README.md)

## Consume records

- Connect a Kafka Platform or KafkaJS consumer to an Iceberg table, a Delta table or both.
- Map source records into the row shape required by each destination.

## Save progress with data

- Commit Iceberg checkpoints alongside the rows and store Delta positions in transaction markers.
- [Publish multiple Iceberg tables and their checkpoints in one catalog transaction](README.md#commit-multiple-iceberg-tables-together).
- Advance the consumer group offset once all selected tables confirm their writes.

## Recover a partial batch

- Inspect confirmed, pending and failed sinks and compare lag by partition.
- Resume from each table’s saved position so completed writes stay intact.

[Quick start: Iceberg](README.md#quick-start-iceberg) · [Read a partially confirmed batch](README.md#read-a-partially-confirmed-batch) · [Read progress after a batch](README.md#read-progress-after-a-batch) · [Local workflow](docs/local-workflow.md)
