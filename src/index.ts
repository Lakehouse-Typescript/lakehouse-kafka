export { KafkaLakehouseError } from './errors.js';
export { IcebergSinkAdapter } from './iceberg-sink.js';
export type { IcebergSinkOptions } from './iceberg-sink.js';
export { DeltaSinkAdapter } from './delta-sink.js';
export type { DeltaSinkOptions } from './delta-sink.js';
export { KafkaLakehouseSink, SinkFanoutError } from './coordinator.js';
export type {
  FanoutResult,
  KafkaLakehouseSinkOptions,
  PoisonBatchFailure,
  SinkProgress,
} from './coordinator.js';
export { kafkaJsOffsetBounds, runKafkaJsSink } from './kafka-js.js';
export type {
  KafkaJsAdminLike,
  KafkaJsConsumerLike,
  KafkaJsRunnerOptions,
  KafkaJsTopicOffsetLike,
} from './kafka-js.js';
export { kafkaPlatformOffsetBounds, runKafkaClientSink } from './kafka-client.js';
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
export type {
  CommitResult,
  DeltaTableLike,
  IcebergCatalogLike,
  IcebergTableIdentifier,
  KafkaOffset,
  KafkaRecord,
  KafkaSource,
  OffsetBounds,
  ResolvedKafkaSource,
  RowMapper,
  SinkAdapter,
  SinkBinding,
  SinkCheckpoint,
  TopicIdentity,
  TopicResetApproval,
} from './types.js';
