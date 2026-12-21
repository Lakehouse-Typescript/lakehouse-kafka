# Changelog

## 0.4.0 — 2026-12-21

### Added

- Export stable sink error codes and write outcomes for application handling.
- Add Arrow exchange scenarios for Iceberg-to-Delta table writes.

### Improved

- Coordinate partition retries and destination writes with explicit commit
  outcomes.
- Keep optional Kafka and lakehouse integration dependencies compatible with
  later releases.

## 0.3.0

### Added

- Retry temporary destination failures with configurable backoff and retry limits.
- Start uncheckpointed partitions from Kafka timestamp lookbacks with
  `initialOffset: 'by_duration:PT15M'`.

### Changed

- Accept `kafka-platform` 0.3.x alongside earlier compatible releases.
- Pass ordered classic partition assignment strategies through to Kafka
  Platform consumers.
- Keep Kafka clients and table adapters as optional peers so applications can
  choose only the integrations they use.

### Fixed

- Keep KafkaJS consumer groups alive while sparse batches wait in the buffer.
- Disable Kafka Platform auto-commit so group offsets follow durable sink commits.
- Keep timestamp lookbacks consistent across later partition assignments.
- Surface aborts and unknown commit outcomes instead of automatically retrying.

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
