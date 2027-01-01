import type { DeltaSinkAdapter } from './delta-sink.js';
import type { IcebergSinkAdapter } from './iceberg-sink.js';
import { KafkaLakehouseError } from './errors.js';
import { lowestNextOffset, offsetBigInt, offsetPartition } from './offset-utils.js';
import type { KafkaOffset, ResolvedKafkaSource } from './types.js';

export interface ConsistentRead {
  readonly source: ResolvedKafkaSource;
  readonly icebergTableUuid: string;
  readonly icebergSnapshotId: bigint;
  readonly deltaTableId: string;
  readonly deltaVersion: bigint;
  /** Exclusive upper bounds for every partition seen by either sink. */
  readonly nextOffsets: ReadonlyMap<number, bigint>;
  includes(position: { topicIdentity: string; partition: number; offset: KafkaOffset }): boolean;
}

/** Pin both snapshots and filter event rows to their common Kafka prefix before aggregating. */
export async function consistentRead<Row extends Record<string, unknown>>(
  iceberg: IcebergSinkAdapter, delta: DeltaSinkAdapter<Row>,
): Promise<ConsistentRead> {
  const [left, right] = await Promise.all([iceberg.readPoint(), delta.readPoint()]);
  const { source } = left;
  if (source.topic !== right.source.topic || source.sourceId !== right.source.sourceId ||
    source.topicIdentity !== right.source.topicIdentity) {
    throw new KafkaLakehouseError('CHECKPOINT_SINK_MISMATCH', 'Consistent reads require the same Kafka source and topic identity');
  }
  const checkpoints = [left.checkpoint, right.checkpoint];
  if (!left.tableUuid || left.snapshotId === undefined || !right.tableId ||
    checkpoints.some((c) => !c.initialized || c.topicIdentity !== source.topicIdentity)) {
    throw new KafkaLakehouseError('INVALID_CHECKPOINT', 'Both tables need a stable identity, snapshot and source checkpoint');
  }
  const offsets = new Map<number, bigint>();
  for (const checkpoint of checkpoints) {
    for (const partition of checkpoint.nextOffsets.keys()) {
      offsets.set(partition, lowestNextOffset(checkpoints, partition));
    }
  }
  const identity = source.topicIdentity;
  return {
    source, icebergTableUuid: left.tableUuid, icebergSnapshotId: left.snapshotId,
    deltaTableId: right.tableId, deltaVersion: right.version, nextOffsets: new Map(offsets),
    includes({ topicIdentity, partition, offset }) {
      offsetPartition(partition);
      return topicIdentity === identity && offsetBigInt(offset) < (offsets.get(partition) ?? 0n);
    },
  };
}
