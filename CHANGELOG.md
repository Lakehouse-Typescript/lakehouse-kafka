# Changelog

## Unreleased

### Added

- Per-partition starting offsets and broker watermark validation.
- Buffered writes across Kafka partitions with checkpoint and progress callbacks.
- Assignment, error, and source identity monitoring hooks.
- Continuous integration and TypeScript lint checks.

### Improved

- Recovery for sparse Kafka offsets, retained low watermarks, and repeated group assignments.
- Writer fencing and topic recreation handling.
- Delta transaction marker retention checks and runtime validation for mapped rows.
