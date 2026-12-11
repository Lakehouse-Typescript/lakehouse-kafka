# Changelog

## 0.2.0

### Added

- Run lakehouse sinks with Kafka Platform's native consumer or KafkaJS.
- Preserve null Kafka header values and repeated header keys.

### Improved

- Share offset recovery, batching, commit, and shutdown behavior across both consumers.
- Apply and await partition seeks before processing records returned by a poll.

## 0.1.0

### Added

- Set an exact starting offset for each Kafka partition.
- Combine writes from several partitions and report progress, assignments, and errors.
- Check topic identity and broker offset bounds.
- Run TypeScript checks and linting in continuous integration.

### Improved

- Recover from offset gaps, retention changes, and Kafka group reassignments.
- Stop older writers from saving after a new writer takes ownership.
- Detect topic recreation and validate mapped rows at runtime.
- Wait up to one second before flushing a batch, unless the record limit is reached.

### Fixed

- Check broker end offsets on fresh reads and cached low offsets on every batch.
- Track offsets KafkaJS skips in transaction control batches.
- Send heartbeats during slow writes and report sink errors through `onError`.
- Keep Delta checkpoint reads in order with writes.
- Keep checkpoint identity stable when the Kafka group ID changes.
- Build TypeScript output before creating a package.
