export { KafkaLakehouseError, getSinkErrorCode } from './errors.js';
export type { SinkErrorCode } from './errors.js';
export type { DestinationRetryEvent, DestinationRetryOptions } from './destination-retry.js';
export type { AtomicIcebergCatalog, AtomicIcebergTable } from './atomic-iceberg.js';
export type { BatchContext } from './batch-admission.js';
export { schemaRegistryMapper } from './schema-registry.js';
export type {
  SchemaRegistryDecoder,
  SchemaRegistryMapperOptions,
  SchemaRegistryMessage,
  SchemaRegistryProjection,
} from './schema-registry.js';
export { IcebergSinkAdapter } from './iceberg-sink.js';
export type { IcebergSinkOptions } from './iceberg-sink.js';
export { DeltaSinkAdapter } from './delta-sink.js';
export { consistentRead, type ConsistentRead } from './consistent-read.js';
export type { DeltaSinkOptions } from './delta-sink.js';
export { KafkaLakehouseSink, SinkFanoutError } from './coordinator.js';
export type {
  AtomicIcebergSinkOptions,
  FanoutResult,
  KafkaLakehouseSinkOptions,
  PoisonBatchFailure,
  SinkProgress,
} from './coordinator.js';
export { kafkaJsOffsetBounds, kafkaJsOffsetsAtTimestamp, runKafkaJsSink } from './kafka-js.js';
export type {
  KafkaJsAdminLike,
  KafkaJsBatchLike,
  KafkaJsConsumerLike,
  KafkaJsEachBatchLike,
  KafkaJsMessageLike,
  KafkaJsRunnerOptions,
  KafkaJsTopicOffsetLike,
} from './kafka-js.js';
export { kafkaPlatformOffsetBounds, kafkaPlatformOffsetsAtTimestamp, runKafkaClientSink } from './kafka-client.js';
export type { KafkaPlatformAdminLike } from './kafka-client.js';
export type {
  KafkaClientConsumerLike,
  KafkaClientConsumerOptions,
  KafkaClientHeader,
  KafkaClientLike,
  KafkaClientNativeConsumerOptions,
  KafkaClientOffsetCommit,
  KafkaClientPartition,
  KafkaClientRecord,
  KafkaClientRebalanceListener,
  KafkaClientRunnerOptions,
} from './kafka-client.js';
export type { KafkaSinkInitialOffset, KafkaSinkRunnerOptions } from './kafka-sink-runner.js';
export type { KafkaGroupOffset } from './kafka-offset-committer.js';
export type { SinkAdapterOptions } from './sink-utils.js';
export type {
  CommitResult,
  DeltaAppendOptions,
  DeltaTableLike,
  IcebergAppendOptions,
  IcebergCatalogLike,
  IcebergLocalCatalogLike,
  IcebergLocalTableLike,
  IcebergMetadataLike,
  IcebergSnapshotLike,
  IcebergTableIdentifier,
  IcebergTransactionLike,
  KafkaHeaders,
  KafkaHeaderValue,
  KafkaOffset,
  KafkaRecord,
  KafkaSource,
  OffsetBounds,
  OffsetRange,
  ResolvedKafkaSource,
  RowMapper,
  SinkAdapter,
  SinkBinding,
  SinkCheckpoint,
  SourceCheckpointOptions,
  TopicIdentity,
  TopicResetApproval,
} from './types.js';
export { isKafkaLakehouseError } from './error-catalog.js';
export { CassandraSinkAdapter, type CassandraSinkOptions, type CassandraStreamSession } from './cassandra-sink.js';
export { PaimonSinkAdapter, type PaimonSinkOptions, type PaimonTableLike } from './paimon-sink.js';
export { isSinkFanoutError } from './error-definitions.js';
