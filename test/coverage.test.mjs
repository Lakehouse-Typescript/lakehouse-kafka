import assert from 'node:assert/strict';
import test from 'node:test';
import {
  checkpointFromPersisted,
  checkTopicIdentity,
  deltaAppId,
  deltaIdentityPrefix,
  deltaSourcePrefix,
  deterministicCommitId,
  encodeSegment,
  icebergCheckpointKey,
  icebergHead,
  icebergTableCheckpointKey,
  legacyDeltaSourcePrefix,
  legacyIcebergCheckpointKey,
  lowestNextOffset,
  mergeNextOffsets,
  offsetBigInt,
  offsetPartition,
  parseDeltaAppId,
  readIcebergCheckpoint,
  recordsAfterCheckpoint,
  resolveSource,
  sortedOffsetObject,
} from '../dist/checkpoint.js';
import { deduplicateBatch, deduplicateRecordsWithRows } from '../dist/batch.js';
import { KafkaLakehouseError, errorCode } from '../dist/errors.js';
import { KafkaLakehouseSink, SinkFanoutError } from '../dist/coordinator.js';
import {
  indexBounds,
  minimumCheckpoint,
  needsInitialPosition,
  replaceCheckpoints,
  sameSourceIdentity,
  startOffset,
  updateCheckpoints,
  validateBounds,
} from '../dist/kafka-offsets.js';
import { KafkaPartitionProgress } from '../dist/kafka-partition-progress.js';
import { createKafkaOffsetCommitter } from '../dist/kafka-offset-committer.js';
import { createBatchBuffer } from '../dist/kafka-batch-buffer.js';
import { resolveDestinationRetry } from '../dist/destination-retry.js';
import { isCommitConflict, normalizeWriterEpoch, TopicIdentityResetGuard } from '../dist/sink-utils.js';
import { DeltaSinkAdapter } from '../dist/delta-sink.js';
import { IcebergSinkAdapter } from '../dist/iceberg-sink.js';
import { kafkaJsOffsetBounds, kafkaJsOffsetsAtTimestamp, runKafkaJsSink } from '../dist/kafka-js.js';
import {
  batchOffsetRanges,
  indexOffsetRanges,
  isPickedOffset,
  parseOffsetRanges,
  reconcileOffsetRanges,
} from '../dist/iceberg-offset-ranges.js';
import { SKIPPED_ROW } from '../dist/skipped-row.js';

const sourceInput = { topic: 'orders', groupId: 'orders-group', topicIdentity: 'incarnation-1' };
const noDestinationRetry = resolveDestinationRetry({ maxRetries: 0 });

function record(partition = 0, offset = '0', topic = 'orders', value = `v-${partition}-${offset}`) {
  return { topic, partition, offset, value };
}

function checkpoint(sink, offsets = new Map(), extra = {}) {
  return {
    sink,
    topicIdentity: 'incarnation-1',
    nextOffsets: offsets,
    writerEpoch: 0n,
    initialized: true,
    ...extra,
  };
}

function persisted({
  topicIdentity = 'incarnation-1', nextOffsets = {}, writerEpoch = '0', commitId = 'commit',
  ...provenance
} = {}) {
  return JSON.stringify({ topicIdentity, nextOffsets, writerEpoch, commitId, ...provenance });
}

test('Iceberg offset ranges validate, merge, reconcile, and select picked offsets', () => {
  assert.equal(parseOffsetRanges(undefined), undefined);
  assert.deepEqual(parseOffsetRanges([]), []);
  assert.deepEqual(parseOffsetRanges([[1, '3', '5']]), [[1, '3', '5']]);
  for (const malformed of [
    null,
    'not an array',
    [null],
    [[1, '2']],
    [['1', '0', '1']],
    [[Number.MAX_SAFE_INTEGER + 1, '0', '1']],
    [[-1, '0', '1']],
    [[1, 0, '1']],
    [[1, '-1', '2']],
    [[1, '0', 1]],
    [[1, '0', '-1']],
    [[1, '2', '2']],
    [[1, '3', '2']],
  ]) {
    assert.throws(() => parseOffsetRanges(malformed), /Malformed offset/u);
  }

  assert.deepEqual(batchOffsetRanges([
    { partition: 2, offset: '4' },
    { partition: 1, offset: '2' },
    { partition: 1, offset: '1' },
    { partition: 1, offset: '1' },
    { partition: 1, offset: '4' },
  ]), [
    [1, '1', '3'],
    [1, '4', '5'],
    [2, '4', '5'],
  ]);

  const next = new Map([[1, 2n], [3, 5n]]);
  const pending = reconcileOffsetRanges(next, [
    [1, '0', '1'],
    [1, '1', '2'],
    [1, '2', '3'],
    [1, '5', '7'],
    [2, '1', '3'],
    [3, '2', '4'],
  ]);
  assert.equal(next.get(1), 3n);
  assert.equal(next.get(3), 5n);
  assert.equal(next.has(2), false);
  assert.deepEqual(pending, [[1, '5', '7'], [2, '1', '3']]);

  const indexed = indexOffsetRanges([
    ...pending,
    [1, '9', '10'],
  ]);
  assert.deepEqual(indexed.get(1), [
    { partition: 1, firstOffset: 5n, nextOffset: 7n },
    { partition: 1, firstOffset: 9n, nextOffset: 10n },
  ]);
  assert.equal(isPickedOffset({ pickedOffsets: indexed }, 1, 5n), true);
  assert.equal(isPickedOffset({ pickedOffsets: indexed }, 1, 9n), true);
  assert.equal(isPickedOffset({ pickedOffsets: indexed }, 1, 8n), false);
  assert.equal(isPickedOffset({ pickedOffsets: indexed }, 1, 10n), false);
  assert.equal(isPickedOffset({ pickedOffsets: indexed }, 1, 4n), false);
  assert.equal(isPickedOffset({ pickedOffsets: indexed }, 2, 0n), false);
  assert.equal(isPickedOffset({ pickedOffsets: indexed }, 3, 6n), false);
});

test('checkpoint helpers validate inputs and preserve stable identities', async () => {
  assert.equal(offsetBigInt('9007199254740993'), 9007199254740993n);
  assert.equal(offsetBigInt(3), 3n);
  assert.throws(() => offsetBigInt(Number.MAX_SAFE_INTEGER + 1), (error) => error.code === 'INVALID_ARGUMENT');
  assert.throws(() => offsetBigInt(-1n), (error) => error.code === 'INVALID_ARGUMENT');
  assert.throws(() => offsetBigInt('not-an-offset'), (error) => error.code === 'INVALID_ARGUMENT');
  offsetPartition(0);
  assert.throws(() => offsetPartition(-1), (error) => error.code === 'INVALID_ARGUMENT');
  assert.throws(() => offsetPartition(1.5), (error) => error.code === 'INVALID_ARGUMENT');

  await assert.rejects(resolveSource({ ...sourceInput, topic: '' }), (error) => error.code === 'INVALID_ARGUMENT');
  await assert.rejects(resolveSource({ ...sourceInput, groupId: '' }), (error) => error.code === 'INVALID_ARGUMENT');
  await assert.rejects(resolveSource({ ...sourceInput, topicIdentity: async () => '' }), (error) => error.code === 'INVALID_ARGUMENT');
  await assert.rejects(resolveSource({ ...sourceInput, topicIdentity: 1 }), (error) => error.code === 'INVALID_ARGUMENT');
  await assert.rejects(resolveSource({ ...sourceInput, sourceId: '  ' }), (error) => error.code === 'INVALID_ARGUMENT');
  await assert.rejects(resolveSource({ ...sourceInput, sourceId: 1 }), (error) => error.code === 'INVALID_ARGUMENT');
  const resolved = await resolveSource({ ...sourceInput, topicIdentity: async () => 'resolved-id' });
  assert.equal(resolved.topicIdentity, 'resolved-id');
  assert.equal(resolved.sourceId, 'orders');
  assert.equal(resolved.legacySourceId, 'orders-group\u0000orders');
  const sameAsLegacy = await resolveSource({ ...sourceInput, sourceId: 'orders-group\u0000orders' });
  assert.equal(sameAsLegacy.legacySourceId, undefined);
  assert.equal(legacyIcebergCheckpointKey(sameAsLegacy), undefined);
  assert.equal(legacyDeltaSourcePrefix(sameAsLegacy), undefined);
  const source = await resolveSource({ ...sourceInput, sourceId: 'orders/source' });
  assert.equal(encodeSegment('orders/source'), 'orders%2Fsource');
  assert.equal(icebergCheckpointKey(source), 'kafka.lakehouse-ts.v1.orders%2Fsource');
  assert.equal(icebergTableCheckpointKey(source, 'branch/a'), `${icebergCheckpointKey(source)}.branch.branch%2Fa`);
  assert.equal(legacyIcebergCheckpointKey(source), 'kafka.lakehouse-ts.v1.orders-group%00orders');
  assert.equal(deltaSourcePrefix(source), 'kafka-lakehouse-ts-v1|orders%2Fsource|');
  assert.equal(legacyDeltaSourcePrefix(source), 'kafka-lakehouse-ts-v1|orders-group%00orders|');
  assert.equal(deltaIdentityPrefix(source), `${deltaSourcePrefix(source)}incarnation-1|`);

  const appId = deltaAppId(source, 4n, 2);
  assert.deepEqual(parseDeltaAppId(deltaSourcePrefix(source), appId), {
    topicIdentity: 'incarnation-1', writerEpoch: 4n, partition: 2,
  });
  assert.equal(parseDeltaAppId('other|', appId), undefined);
  assert.equal(parseDeltaAppId(deltaSourcePrefix(source), `${deltaIdentityPrefix(source)}bad`), undefined);
  assert.equal(parseDeltaAppId(deltaSourcePrefix(source), `${deltaSourcePrefix(source)}%ZZ|e|1|p|0`), undefined);
  assert.equal(parseDeltaAppId(deltaSourcePrefix(source), `${deltaSourcePrefix(source)}id|e|-1|p|0`), undefined);
  assert.equal(parseDeltaAppId(deltaSourcePrefix(source), `${deltaSourcePrefix(source)}id|e|1|p|-1`), undefined);

  assert.equal(icebergHead({ 'current-snapshot-id': -1n }, 'main'), undefined);
  assert.equal(icebergHead({ 'current-snapshot-id': '-1' }, 'main'), undefined);
  assert.equal(icebergHead({ refs: { dev: { 'snapshot-id': 8 } } }, 'dev'), 8n);
  assert.equal(icebergHead({}, 'missing'), undefined);
  assert.throws(() => icebergHead({ 'current-snapshot-id': -2 }, 'main'), (error) => error.code === 'INVALID_CHECKPOINT');
  assert.throws(() => icebergHead({ 'current-snapshot-id': Number.MAX_SAFE_INTEGER + 1 }, 'main'),
    (error) => error.code === 'INVALID_CHECKPOINT');

  assert.equal(checkpointFromPersisted('iceberg', undefined).initialized, false);
  const converted = checkpointFromPersisted('iceberg', {
    topicIdentity: 'id', nextOffsets: { 2: '11' }, writerEpoch: '5', commitId: 'c',
  });
  assert.equal(converted.nextOffsets.get(2), 11n);
  assert.equal(converted.writerEpoch, 5n);
  assert.equal(await checkTopicIdentity(checkpoint('sink'), 'incarnation-1'), false);
  assert.equal(await checkTopicIdentity(checkpoint('sink', new Map(), { topicIdentity: 'old' }), 'old'), false);
  await assert.rejects(checkTopicIdentity(checkpoint('sink', new Map(), { topicIdentity: 'old' }), 'new'),
    (error) => error.code === 'TOPIC_RECREATED');
  await assert.rejects(checkTopicIdentity(checkpoint('sink', new Map(), { topicIdentity: 'old' }), 'new', () => false),
    (error) => error.code === 'TOPIC_RECREATED');
  assert.equal(await checkTopicIdentity(checkpoint('sink', new Map(), { topicIdentity: 'old' }), 'new', () => true), true);

  const merged = mergeNextOffsets(new Map([[0, 8n]]), [record(0, '3'), record(1, '6')]);
  assert.deepEqual([...merged], [[0, 8n], [1, 7n]]);
  assert.deepEqual(recordsAfterCheckpoint([record(0, '7'), record(0, '8'), record(1, '0')], new Map([[0, 8n]])), [
    record(0, '8'), record(1, '0'),
  ]);
  assert.deepEqual(sortedOffsetObject(new Map([[3, 9n], [1, 5n]])), { 1: '5', 3: '9' });
  assert.match(deterministicCommitId(source, [record(1, '5'), record(0, '7'), record(1, '3')]), /0:7-7,1:3-5$/u);
  assert.match(deterministicCommitId(source, [record(0, '5'), record(0, '6')]), /0:5-6$/u);
  assert.match(deterministicCommitId(source, []), /empty$/u);
  assert.equal(lowestNextOffset([], 0), 0n);
  assert.equal(lowestNextOffset([checkpoint('missing')], 0), 0n);
  assert.equal(lowestNextOffset([checkpoint('a', new Map([[0, 9n]])), checkpoint('b')], 0), 0n);
});

test('Iceberg checkpoint reader handles malformed ancestry and table properties', () => {
  const key = 'kafka.lakehouse-ts.v1.orders';
  const valid = persisted({ nextOffsets: { 0: '3' }, writerEpoch: '2', commitId: 'c2' });
  assert.equal(readIcebergCheckpoint({}, 'main', key), undefined);
  assert.equal(readIcebergCheckpoint({ 'current-snapshot-id': -1 }, 'main', key), undefined);
  assert.throws(() => readIcebergCheckpoint({ snapshots: [{ 'snapshot-id': 'bad' }] }, 'main', key),
    (error) => error.code === 'INVALID_CHECKPOINT');
  assert.throws(() => readIcebergCheckpoint({ snapshots: [
    { 'snapshot-id': 1 }, { 'snapshot-id': '1' },
  ] }, 'main', key), (error) => error.code === 'INVALID_CHECKPOINT');
  assert.throws(() => readIcebergCheckpoint({ 'current-snapshot-id': 1, snapshots: [] }, 'main', key),
    (error) => error.code === 'CHECKPOINT_EXPIRED');
  assert.throws(() => readIcebergCheckpoint({
    'current-snapshot-id': 1,
    snapshots: [{ 'snapshot-id': 1, 'parent-snapshot-id': 2 }, { 'snapshot-id': 2, 'parent-snapshot-id': 1 }],
  }, 'main', key), (error) => error.code === 'INVALID_CHECKPOINT');
  assert.throws(() => readIcebergCheckpoint({
    'current-snapshot-id': 1,
    snapshots: [{ 'snapshot-id': 1, 'parent-snapshot-id': -2 }],
  }, 'main', key), (error) => error.code === 'INVALID_CHECKPOINT');
  assert.throws(() => readIcebergCheckpoint({
    'current-snapshot-id': 1,
    snapshots: [{ 'snapshot-id': 1, 'parent-snapshot-id': 2 }],
  }, 'main', key), (error) => error.code === 'CHECKPOINT_EXPIRED');
  assert.throws(() => readIcebergCheckpoint({
    'current-snapshot-id': 1,
    snapshots: [{ 'snapshot-id': 1, summary: { 'source-snapshot-id': 'bad' } }],
  }, 'main', key), (error) => error.code === 'INVALID_CHECKPOINT');

  for (const malformed of ['{', 'null', '[]', '"text"', '{"topicIdentity":"id"}', JSON.stringify({
    topicIdentity: 'id', nextOffsets: { 0: 'not-an-offset' }, writerEpoch: '1', commitId: 'c',
  }), JSON.stringify({
    topicIdentity: 'id', nextOffsets: { '01': '2' }, writerEpoch: '1', commitId: 'c',
  }), JSON.stringify({ topicIdentity: 'id', nextOffsets: {}, writerEpoch: '-1', commitId: 'c' })]) {
    assert.throws(() => readIcebergCheckpoint({
      'current-snapshot-id': 1,
      snapshots: [{ 'snapshot-id': 1, summary: { [key]: malformed } }],
    }, 'main', key), (error) => error.code === 'INVALID_CHECKPOINT');
  }

  // A property is usable only at the exact missing parent. Stale alias
  // properties must never contribute offsets from a different history.
  const bound = persisted({ snapshotId: '1', nextOffsets: { 0: '3' }, writerEpoch: '2', commitId: 'c2' });
  const tableProperties = {
    'current-snapshot-id': 2,
    snapshots: [{ 'snapshot-id': 2, 'parent-snapshot-id': 1, summary: {} }],
    properties: {
      a: bound,
      b: persisted({ snapshotId: '8', nextOffsets: { 1: '8' }, writerEpoch: '4', commitId: 'c4' }),
    },
  };
  const read = (properties) => readIcebergCheckpoint(
    { ...tableProperties, properties }, 'main', 'absent', ['a', 'b']);
  assert.deepEqual(read(tableProperties.properties).nextOffsets, { 0: '3' });
  assert.equal(read({ a: bound, b: bound }).writerEpoch, '2');
  assert.throws(() => read({ a: bound, b: persisted({ snapshotId: '1', nextOffsets: { 1: '8' } }) }),
    { code: 'INVALID_CHECKPOINT' });
  for (const snapshotId of [1, '-1', '01', '1.0', null]) {
    assert.throws(() => read({ a: persisted({ snapshotId }) }), { code: 'INVALID_CHECKPOINT' });
  }
  for (const property of [valid, tableProperties.properties.b]) {
    assert.throws(() => read({ a: property }), { code: 'CHECKPOINT_EXPIRED' });
  }
  // An unrelated older snapshot can remain while the branch's last Kafka
  // checkpoint has expired. Its exact ID is still in the retained parent link.
  const rewrittenHead = readIcebergCheckpoint({
    'current-snapshot-id': 3,
    snapshots: [
      { 'snapshot-id': 1, summary: { [key]: valid } },
      { 'snapshot-id': 3, 'parent-snapshot-id': 2, summary: {} },
    ],
    properties: {
      a: persisted({ snapshotId: '2', nextOffsets: { 0: '12', 1: '4' }, writerEpoch: '5', commitId: 'c5' }),
    },
  }, 'main', key, 'a');
  assert.deepEqual(rewrittenHead.nextOffsets, { 0: '12', 1: '4' });
  assert.equal(rewrittenHead.writerEpoch, '5');
  assert.equal(rewrittenHead.commitId, 'c5');

  const validBranchWithMalformedOffBranchMarker = readIcebergCheckpoint({
    'current-snapshot-id': 1,
    snapshots: [
      { 'snapshot-id': 1, summary: { [key]: valid } },
      { 'snapshot-id': 9, summary: { [key]: '{malformed' } },
    ],
  }, 'main', key);
  assert.equal(validBranchWithMalformedOffBranchMarker.commitId, 'c2');

  assert.throws(() => readIcebergCheckpoint({
    'current-snapshot-id': 1, properties: { a: bound },
  }, 'main', 'absent', 'a'), { code: 'CHECKPOINT_EXPIRED' });
});

test('Iceberg table-property checkpoints count only while their commit is on the branch', () => {
  const key = 'kafka.lakehouse-ts.v1.orders';
  const at = (offset, commitId) => persisted({ nextOffsets: { 0: String(offset) }, commitId });
  const history = [
    { 'snapshot-id': 1, summary: { [key]: at(10, 'c1') } },
    { 'snapshot-id': 2, 'parent-snapshot-id': 1, summary: { [key]: at(20, 'c2') } },
    { 'snapshot-id': 3, 'parent-snapshot-id': 2, summary: { [key]: at(30, 'c3') } },
  ];
  const read = (metadata) => readIcebergCheckpoint(metadata, 'main', key, 'p')?.nextOffsets;
  // The property was written by the head commit.
  assert.deepEqual(read({ 'current-snapshot-id': 3, snapshots: history, properties: { p: at(30, 'c3') } }),
    { 0: '30' });
  // A rollback to snapshot 1 leaves the property at snapshot 3's offsets.
  assert.deepEqual(read({ 'current-snapshot-id': 1, snapshots: history, properties: { p: at(30, 'c3') } }),
    { 0: '10' });
  // So does a branch promoted over main from other history.
  assert.deepEqual(read({
    'current-snapshot-id': 4,
    snapshots: [...history, { 'snapshot-id': 4, 'parent-snapshot-id': 1, summary: { [key]: at(15, 'c4') } }],
    properties: { p: at(30, 'c3') },
  }), { 0: '15' });
  // After that history expired, a complete branch history still rules it out.
  assert.equal(read({ 'current-snapshot-id': 1, snapshots: history.slice(0, 1), properties: { p: at(30, 'c3') } })
    ?.[0], '10');
  assert.equal(read({
    'current-snapshot-id': 5,
    snapshots: [{ 'snapshot-id': 5, summary: { operation: 'replace' } }],
    properties: { p: at(30, 'c3') },
  }), undefined);
  const pick = (source) => ({
    'snapshot-id': 6, 'parent-snapshot-id': 1, summary: { 'source-snapshot-id': String(source) },
  });
  // The first source append was based on the destination's known prefix.
  assert.deepEqual(read({
    'current-snapshot-id': 6, snapshots: [...history, pick(2)], properties: { p: at(30, 'c3') },
  }), { 0: '20' });
  // Only the tail was picked. An old cumulative marker cannot identify its rows.
  assert.throws(() => read({
    'current-snapshot-id': 6, snapshots: [...history, pick(3)], properties: { p: at(30, 'c3') },
  }), { code: 'INVALID_CHECKPOINT' });
  assert.throws(() => read({
    'current-snapshot-id': 6, snapshots: [...history, pick(99)],
  }), { code: 'INVALID_CHECKPOINT' });
  // A legacy property with a repeated batch ID cannot override the native checkpoint.
  assert.deepEqual(read({
    'current-snapshot-id': 1, snapshots: history, properties: { p: at(30, 'c1') },
  }), { 0: '10' });
  const pinned = persisted({ snapshotId: '3', nextOffsets: { 0: '30' }, commitId: 'c3' });
  assert.deepEqual(read({
    'current-snapshot-id': 9,
    snapshots: [{ 'snapshot-id': 9, 'parent-snapshot-id': 3, summary: {} }],
    properties: { p: pinned },
  }), { 0: '30' });
  // A property from an off-branch snapshot has a different ID.
  assert.throws(() => read({
    'current-snapshot-id': 9,
    snapshots: [
      { 'snapshot-id': 9, 'parent-snapshot-id': 1, summary: {} },
      { 'snapshot-id': 3, 'parent-snapshot-id': 2, summary: { [key]: at(30, 'c3') } },
    ],
    properties: { p: pinned },
  }), (error) => error.code === 'CHECKPOINT_EXPIRED');
});

test('Iceberg preserves sparse picked offsets without adopting the origin watermark', () => {
  const key = 'kafka.lakehouse-ts.v1.orders';
  const at = (offset, commitId, fields = {}) =>
    persisted({ nextOffsets: { 0: String(offset) }, commitId, ...fields });
  const native = { 'snapshot-id': 1, summary: { [key]: at(1, 'c1') } };
  const source = {
    'snapshot-id': 3, 'parent-snapshot-id': 2,
    summary: { [key]: at(6, 'c3', { batchOffsets: [[0, '3', '4'], [0, '5', '6']] }) },
  };
  const pick = {
    'snapshot-id': 4, 'parent-snapshot-id': 1, summary: { 'source-snapshot-id': '3' },
  };
  const restored = readIcebergCheckpoint({
    'current-snapshot-id': 4,
    snapshots: [native, source, pick],
    properties: { p: at(6, 'c3') },
  }, 'main', key, 'p');
  assert.deepEqual(restored.nextOffsets, { 0: '1' });
  assert.deepEqual(restored.pendingOffsets, [[0, '3', '4'], [0, '5', '6']]);
  const rootPick = readIcebergCheckpoint({
    'current-snapshot-id': 4,
    snapshots: [native, { 'snapshot-id': 3, summary: source.summary }, pick],
  }, 'main', key, 'p');
  assert.deepEqual(rootPick.nextOffsets, { 0: '1' });
  assert.deepEqual(rootPick.pendingOffsets, restored.pendingOffsets);
  assert.throws(() => readIcebergCheckpoint({
    'current-snapshot-id': 5,
    snapshots: [
      native,
      {
        'snapshot-id': 6, 'parent-snapshot-id': 2,
        summary: { [key]: at(4, 'c6', {
          topicIdentity: 'other-incarnation',
          batchOffsets: [[0, '3', '4']],
        }) },
      },
      { 'snapshot-id': 5, 'parent-snapshot-id': 1, summary: { 'source-snapshot-id': '6' } },
    ],
  }, 'main', key, 'p'), (error) => error.code === 'INVALID_CHECKPOINT');
  assert.throws(() => readIcebergCheckpoint({
    'current-snapshot-id': 4,
    snapshots: [source, pick],
  }, 'main', key, 'p'), { code: 'CHECKPOINT_EXPIRED' });

  // An intervening native write persisted the two ranges before the source
  // expired. Only the range starting at the new watermark can be folded in.
  const reconciled = readIcebergCheckpoint({
    'current-snapshot-id': 5,
    snapshots: [native, pick, {
      'snapshot-id': 5, 'parent-snapshot-id': 4,
      summary: { [key]: at(3, 'c5', { pendingOffsets: restored.pendingOffsets }) },
    }],
  }, 'main', key, 'p');
  assert.deepEqual(reconciled.nextOffsets, { 0: '4' });
  assert.deepEqual(reconciled.pendingOffsets, [[0, '5', '6']]);
});

test('Iceberg sink skips a picked row that is already in the destination table', async () => {
  const source = await resolveSource(sourceInput);
  const key = icebergCheckpointKey(source);
  const catalog = new MemoryIcebergCatalog({
    'current-snapshot-id': 1n,
    snapshots: [{
      'snapshot-id': 1n,
      summary: {
        [key]: persisted({
          nextOffsets: { 0: '1' },
          pendingOffsets: [[0, '2', '3']],
        }),
      },
    }],
    properties: {},
  });
  const sink = new IcebergSinkAdapter(catalog, tableIdentifier, sourceInput);

  const result = await sink.writeBatch([record(0, '2')], [{ id: 2 }]);

  assert.equal(result.insertedRows, 0);
  assert.equal(catalog.appendCalls.length, 0);
  assert.deepEqual(result.checkpoint.pickedOffsets.get(0), [
    { partition: 0, firstOffset: 2n, nextOffset: 3n },
  ]);
});

test('deduplication keeps topic and partition boundaries with mixed and out-of-order offsets', () => {
  const position = 9_007_199_254_740_993n;
  const first = record(0, position.toString(), 'events', 'a');
  const batch = [
    first, { ...first, partition: 1 }, { ...first, topic: 'other' },
    { ...first, offset: position - 1n }, { ...first, offset: 0 },
  ];
  const replay = [...batch, { ...first, offset: position }, { ...first, offset: '0000' }];
  assert.deepEqual(deduplicateBatch(replay), batch);
  const rows = replay.map(({ offset }) => ({ offset: BigInt(offset) }));
  assert.deepEqual(deduplicateRecordsWithRows(replay, rows), { records: batch, rows: rows.slice(0, batch.length) });
  rows[batch.length] = { offset: 1n };
  assert.throws(() => deduplicateRecordsWithRows(replay, rows), /conflicting records/u);
});

test('Iceberg batch ranges coalesce runs without bridging gaps across partitions', () => {
  const base = 9_007_199_254_740_993n;
  const run = (partition, first, count) => Array.from({ length: count }, (_, i) =>
    ({ partition, offset: base + BigInt(first + i) }));
  assert.deepEqual(batchOffsetRanges([
    ...run(1, 4, 3), ...run(0, 0, 128), ...run(1, 0, 2),
    ...run(0, 127, 3), ...run(1, 7, 2), ...run(0, 131, 2),
  ]), [
    [0, String(base), String(base + 130n)],
    [0, String(base + 131n), String(base + 133n)],
    [1, String(base), String(base + 2n)],
    [1, String(base + 4n), String(base + 9n)],
  ]);
});

test('batch helpers reject malformed rows and detect record or row conflicts', () => {
  const first = record(0, '1', 'orders', { id: 1 });
  assert.deepEqual(deduplicateBatch([]), []);
  assert.throws(() => deduplicateBatch([first, { ...first, value: { id: 2 } }]),
    (error) => error.code === 'INVALID_ARGUMENT');
  assert.equal(deduplicateRecordsWithRows([first, { ...first, offset: 1n }],
    [{ id: 1 }, { id: 1 }]).records.length, 1);
  const headered = { ...first, headers: { trace: [Buffer.from('trace-a'), 'trace-b'] } };
  const headerReplay = { ...headered, headers: { trace: [Buffer.from('trace-a'), 'trace-b'] } };
  assert.equal(deduplicateRecordsWithRows([headered, headerReplay],
    [{ id: 1 }, { id: 1 }]).records.length, 1);
  assert.throws(() => deduplicateRecordsWithRows([first], []), (error) => error.code === 'INVALID_ARGUMENT');
  for (const row of [null, [], 'value', 4]) {
    assert.throws(() => deduplicateRecordsWithRows([first], [row]), (error) => error.code === 'INVALID_ARGUMENT');
  }
  assert.throws(() => deduplicateRecordsWithRows([first, first], [{ id: 1 }, { id: 2 }]),
    (error) => error.code === 'INVALID_ARGUMENT');
  assert.throws(() => deduplicateRecordsWithRows(
    [first, { ...first, value: Buffer.from('different') }], [{ id: 1 }, { id: 2 }]),
  (error) => error.code === 'INVALID_ARGUMENT');
  const deduped = deduplicateRecordsWithRows([first, first], [{ id: 1 }, { id: 1 }]);
  assert.equal(deduped.records.length, 1);
  assert.deepEqual(deduped.rows, [{ id: 1 }]);
  const skipped = deduplicateRecordsWithRows([first], [SKIPPED_ROW]);
  assert.equal(skipped.rows[0], SKIPPED_ROW);
});

test('offset helpers cover checkpoint, bounds, and replacement branches', () => {
  const checkpoints = new Map([
    ['a', checkpoint('a', new Map([[0, 10n]]))],
    ['b', checkpoint('b', new Map([[0, 12n]]))],
  ]);
  assert.equal(minimumCheckpoint(new Map(), 0, 4n), 4n);
  assert.equal(minimumCheckpoint(checkpoints, 0), 10n);
  assert.equal(needsInitialPosition(checkpoints, 0), false);
  assert.equal(needsInitialPosition(checkpoints, 1), true);
  assert.equal(needsInitialPosition(new Map([...checkpoints, ['c', checkpoint('c')]]), 0), true);
  const source = { sourceId: 's', topicIdentity: 'i' };
  assert.equal(sameSourceIdentity(source, { ...source }), true);
  assert.equal(sameSourceIdentity(source, { ...source, sourceId: 'other' }), false);
  assert.equal(sameSourceIdentity(source, { ...source, topicIdentity: 'new' }), false);
  assert.equal(startOffset(checkpoints, 0, 'earliest'), 10n);
  const bounds = indexBounds([{ partition: 3, low: 20n, high: 30n }]);
  assert.equal(startOffset(new Map(), 3, 'earliest', bounds), 20n);
  assert.equal(startOffset(new Map(), 3, 'latest', bounds), 30n);
  assert.equal(startOffset(new Map(), 3, 'latest', undefined, 8), 8n);
  assert.equal(startOffset(new Map(), 3, 'by_duration:PT15M', undefined, undefined,
    new Map([[3, 8n]])), 8n);
  assert.equal(startOffset(new Map(), 3, 'by_duration:PT15M',
    bounds, undefined, new Map([[3, -1n]])), 30n);
  assert.equal(startOffset(checkpoints, 0, 'by_duration:PT15M', undefined, undefined,
    new Map([[0, 5n]])), 10n);
  assert.equal(startOffset(new Map(), 3, 'earliest'), 0n);
  assert.equal(startOffset(checkpoints, 0, 'latest', indexBounds([{ partition: 0, low: 0n, high: 14n }])), 10n);
  assert.equal(startOffset(checkpoints, 0, 'latest'), 10n);
  const pickedCheckpoint = checkpoint('picked', new Map(), {
    pickedOffsets: new Map([[0, [{ partition: 0, firstOffset: 8n, nextOffset: 12n }]]]),
  });
  assert.throws(() => validateBounds(new Map([['picked', pickedCheckpoint]]), indexBounds([
    { partition: 0, low: 0n, high: 11n },
  ]), 'earliest'), (error) => error.code === 'OFFSET_REGRESSION');
  assert.throws(() => startOffset(new Map(), 3, 'latest'), (error) => error.code === 'INVALID_ARGUMENT');
  assert.throws(() => startOffset(new Map([
    ['a', checkpoint('a', new Map([[3, 5n]]))], ['b', checkpoint('b')],
  ]), 3, 'latest'), (error) => error.code === 'INVALID_ARGUMENT');
  assert.throws(() => validateBounds(checkpoints, indexBounds([{ partition: 0, low: 11n, high: 20n }]), 'earliest'),
    (error) => error.code === 'OFFSET_RETENTION_GAP');
  assert.throws(() => validateBounds(checkpoints, indexBounds([{ partition: 0, low: 0n, high: 9n }]), 'earliest'),
    (error) => error.code === 'OFFSET_REGRESSION');
  validateBounds(checkpoints, indexBounds([{ partition: 1, low: 0n, high: 0n }]), 'earliest', undefined, true, [0]);
  const target = new Map([['old', checkpoint('old')]]);
  updateCheckpoints(target, new Map([
    ['a', { checkpoint: checkpoint('a') }], ['b', {}],
  ]));
  assert.equal(target.has('a'), true);
  assert.equal(target.has('b'), false);
  replaceCheckpoints(target, new Map([['new', checkpoint('new')]]));
  assert.deepEqual([...target.keys()], ['new']);
});

test('error and sink utility helpers return stable classifications', async () => {
  const error = new KafkaLakehouseError('INVALID_ARGUMENT', 'bad input', { cause: new Error('cause') });
  assert.equal(error.name, 'KafkaLakehouseError');
  assert.equal(errorCode(error), 'INVALID_ARGUMENT');
  assert.equal(errorCode(null), undefined);
  assert.equal(errorCode('error'), undefined);
  assert.equal(errorCode({ code: 4 }), undefined);
  assert.equal(errorCode({ code: 'CUSTOM' }), 'CUSTOM');
  assert.equal(normalizeWriterEpoch(2), 2n);
  assert.equal(normalizeWriterEpoch(3n), 3n);
  assert.throws(() => normalizeWriterEpoch(Number.MAX_SAFE_INTEGER + 1), (value) => value.code === 'INVALID_ARGUMENT');
  assert.throws(() => normalizeWriterEpoch(-1n), (value) => value.code === 'INVALID_ARGUMENT');
  assert.equal(isCommitConflict(null), false);
  assert.equal(isCommitConflict('no'), false);
  for (const candidate of [
    { code: 'COMMIT_CONFLICT' }, { code: 'DELTA_COMMIT_CONFLICT' },
    { deltaCode: 'COMMIT_CONFLICT' }, { icebergCode: 'COMMIT_CONFLICT' },
    { status: 409 }, { statusCode: 409 },
  ]) assert.equal(isCommitConflict(candidate), true);
  assert.equal(isCommitConflict({ status: 500 }), false);

  const guard = new TopicIdentityResetGuard();
  assert.equal(await guard.check(checkpoint('s', new Map(), { topicIdentity: undefined }), 'new'), false);
  assert.equal(await guard.check(checkpoint('s'), 'incarnation-1'), false);
  let approvals = 0;
  assert.equal(await guard.check(checkpoint('s', new Map(), { topicIdentity: 'old' }), 'new', () => {
    approvals += 1;
    return true;
  }), true);
  assert.equal(await guard.check(checkpoint('s', new Map(), { topicIdentity: 'old' }), 'new', () => {
    approvals += 1;
    return false;
  }), true);
  assert.equal(approvals, 1);
});

test('partition progress tracks seeks, filtered batches, and durable completion', () => {
  const progress = new KafkaPartitionProgress();
  progress.onProcessedBatchEnd(4, { lastOffset: '2', batchSize: 1, durableNext: 3n });
  assert.equal(progress.assignmentStart(4), undefined);
  assert.equal(progress.filteredNext(4, 7n), 7n);
  progress.assign(0, 5n);
  progress.assign(1, 8n);
  progress.advanceFilteredNext(0, 4n);
  progress.advanceFilteredNext(0, 6n);
  assert.equal(progress.filteredNext(0), 6n);
  assert.deepEqual([...progress.assignmentStarts()], [[0, 5n], [1, 8n]]);
  progress.markSought(0, 12n);
  assert.equal(progress.hasSought(0, 12n), true);
  progress.onProcessedBatchEnd(0, { firstOffset: '6', lastOffset: '6', batchSize: 0, durableNext: 6n });
  assert.equal(progress.filteredNext(0), 7n);
  progress.recordCompletedBatch(0, 2, 7n);
  progress.onProcessedBatchEnd(0, { lastOffset: '8', batchSize: 1, durableNext: 9n });
  progress.recordCompletedBatch(0, 2, 7n);
  progress.onProcessedBatchEnd(0, { lastOffset: '8', batchSize: 2, durableNext: 6n });
  assert.equal(progress.filteredNext(0), 7n);
  progress.recordCompletedBatch(0, 2, 7n);
  progress.onProcessedBatchEnd(0, { lastOffset: '9', batchSize: 2, durableNext: 9n });
  assert.equal(progress.filteredNext(0), 10n);
  progress.clearAssignment();
  assert.equal(progress.assignmentStart(0), undefined);
  assert.equal(progress.hasSought(0, 12n), false);
});

test('offset committer tracks assignments without advancing and filters stale offsets', async () => {
  const batches = [];
  const consumer = { async commitOffsets(offsets) { batches.push(offsets); } };
  const reported = [];
  const committer = createKafkaOffsetCommitter(consumer, async (error) => { reported.push(error); });
  await committer.assign('orders', new Map([[0, 5n], [1, 10n]]));
  assert.equal(batches.length, 0);
  await committer.commit([
    { topic: 'other', partition: 0, offset: '2' },
    { topic: 'orders', partition: 3, offset: '2' },
  ]);
  assert.equal(batches.length, 0);
  await committer.commit([
    { topic: 'orders', partition: 1, offset: '11' },
    { topic: 'orders', partition: 0, offset: '7' },
    { topic: 'orders', partition: 0, offset: '6' },
  ]);
  assert.deepEqual(batches[0], [
    { topic: 'orders', partition: 0, offset: '7' },
    { topic: 'orders', partition: 1, offset: '11' },
  ]);
  committer.revoke();
  await committer.commit([{ topic: 'orders', partition: 0, offset: '8' }]);
  assert.equal(batches.length, 1);
  await committer.close();
  await committer.close();
  await committer.assign('orders', new Map([[0, 9n]]));
  await committer.commit([{ topic: 'orders', partition: 0, offset: '10' }]);
  committer.revoke();
  assert.equal(batches.length, 1);
  assert.deepEqual(reported, []);
});

test('offset committer retries failures and serializes a newer durable offset', async () => {
  const calls = [];
  const reported = [];
  let releaseFirst;
  const firstBlocked = new Promise((resolve) => { releaseFirst = resolve; });
  const consumer = {
    async commitOffsets(offsets) {
      calls.push(offsets);
      if (calls.length === 1) await firstBlocked;
      if (calls.length === 2) throw new Error('retry this commit');
    },
  };
  const committer = createKafkaOffsetCommitter(consumer, async (error) => { reported.push(error.message); });
  const first = committer.commit([{ topic: 'orders', partition: 0, offset: '1' }]);
  await new Promise((resolve) => setImmediate(resolve));
  const second = committer.commit([{ topic: 'orders', partition: 0, offset: '2' }]);
  releaseFirst();
  await first;
  await assert.rejects(second, /retry this commit/u);
  await new Promise((resolve) => setTimeout(resolve, 300));
  assert.equal(calls.length, 3);
  assert.deepEqual(calls[2], [{ topic: 'orders', partition: 0, offset: '2' }]);
  assert.deepEqual(reported, ['retry this commit']);
  await committer.close();

  let rejectInFlight;
  const blocked = new Promise((_, reject) => { rejectInFlight = reject; });
  const closing = createKafkaOffsetCommitter({ commitOffsets: () => blocked }, async () => {});
  const pendingCommit = closing.commit([{ topic: 'orders', partition: 0, offset: '1' }]);
  await new Promise((resolve) => setImmediate(resolve));
  const closePromise = closing.close();
  rejectInFlight(new Error('close while committing'));
  await assert.rejects(pendingCommit, /close while committing/u);
  await closePromise;

  let finishReport;
  let reportStarted;
  const reportStartedPromise = new Promise((resolve) => { reportStarted = resolve; });
  const reportPending = new Promise((resolve) => { finishReport = resolve; });
  const closingDuringReport = createKafkaOffsetCommitter({
    async commitOffsets() { throw new Error('close during report'); },
  }, async () => {
    reportStarted();
    await reportPending;
  });
  const failingCommit = closingDuringReport.commit([{ topic: 'orders', partition: 0, offset: '1' }]);
  await reportStartedPromise;
  const reportClose = closingDuringReport.close();
  finishReport();
  await assert.rejects(failingCommit, /close during report/u);
  await reportClose;
});

test('offset committer cancels retry timers for newer offsets and ignores old generations', async () => {
  let attempts = 0;
  const immediateRetry = createKafkaOffsetCommitter({
    async commitOffsets() {
      attempts += 1;
      if (attempts === 1) throw new Error('retry timer pending');
    },
  }, async () => {});
  await assert.rejects(immediateRetry.commit([{ topic: 'orders', partition: 0, offset: '1' }]), /retry timer pending/u);
  await immediateRetry.commit([{ topic: 'orders', partition: 0, offset: '2' }]);
  assert.equal(attempts, 2);
  await immediateRetry.close();

  let resolveCommit;
  const pending = new Promise((resolve) => { resolveCommit = resolve; });
  const generationCommitter = createKafkaOffsetCommitter({ commitOffsets: () => pending }, async () => {});
  const oldCommit = generationCommitter.commit([{ topic: 'orders', partition: 0, offset: '1' }]);
  await new Promise((resolve) => setImmediate(resolve));
  generationCommitter.revoke();
  resolveCommit();
  await oldCommit;
  await generationCommitter.close();
});

test('revocation cancels a group commit queued for the next microtask', async () => {
  const calls = [];
  const committer = createKafkaOffsetCommitter({
    async commitOffsets(offsets) { calls.push(offsets); },
  }, async () => {});
  const old = committer.commit([{ topic: 'orders', partition: 0, offset: '5' }]);
  committer.revoke();
  await committer.assign('orders', new Map([[0, 0n]]));
  await old;
  await committer.commit([{ topic: 'orders', partition: 0, offset: '2' }]);
  await committer.close();
  assert.deepEqual(calls, [[{ topic: 'orders', partition: 0, offset: '2' }]]);
});

function batchPayload({ offset = '0', running = true, stale = false, heartbeat = async () => {} } = {}) {
  return {
    batch: { topic: 'orders', partition: 0, messages: [{ offset }] },
    isRunning: () => running,
    isStale: () => stale,
    resolveThrough() {},
    heartbeat,
  };
}

function bufferResult(offset = 0n, statuses = new Map()) {
  return { source: {}, statuses, targetOffsets: new Map([[0, offset + 1n]]), safeOffsets: new Map([[0, offset + 1n]]) };
}

class MemoryDeltaTable {
  constructor(state = {}) {
    this.state = {
      version: 0n,
      transactions: new Map(),
      rows: [],
      failures: [],
      ...state,
    };
  }

  get version() { return this.state.version; }
  get metadata() { return this.state.metadata; }
  files() { return this.state.rows.length > 0 ? [{}] : []; }
  async latest() { return this; }
  transactionVersions(prefix) {
    return new Map([...this.state.transactions].filter(([appId]) => appId.startsWith(prefix)));
  }
  async append(rows, options) {
    if (this.state.failures.length > 0) throw this.state.failures.shift();
    const { appId, version } = options.transaction;
    const known = this.state.transactions.get(appId);
    if (known !== undefined && known >= version) return this;
    this.state.version += 1n;
    this.state.transactions.set(appId, version);
    this.state.rows.push(...rows);
    return this;
  }
}

class MemoryIcebergCatalog {
  constructor(metadata = { 'current-snapshot-id': -1n, snapshots: [], properties: {} }) {
    this.metadata = metadata;
    this.nextSnapshotId = 1n;
    this.beforeTransactionFailures = [];
    this.afterTransactionFailures = [];
    this.appendCalls = [];
  }

  async loadTableMetadata() { return { metadata: this.metadata }; }

  async transaction(_identifier, work) {
    if (this.beforeTransactionFailures.length > 0) throw this.beforeTransactionFailures.shift();
    const transaction = {
      table: { metadata: this.metadata },
      updateProperties: (updates) => {
        this.metadata = {
          ...this.metadata,
          properties: { ...this.metadata.properties, ...updates },
        };
      },
      append: async (rows, options = {}) => {
        this.appendCalls.push({ rows, options });
        const id = this.nextSnapshotId++;
        const branch = options.branch ?? 'main';
        const parent = branch === 'main'
          ? this.metadata['current-snapshot-id']
          : this.metadata.refs?.[branch]?.['snapshot-id'];
        this.metadata = {
          ...this.metadata,
          ...(branch === 'main'
            ? { 'current-snapshot-id': id }
            : { refs: { ...this.metadata.refs, [branch]: { 'snapshot-id': id, type: 'branch' } } }),
          snapshots: [
            ...(this.metadata.snapshots ?? []),
            {
              'snapshot-id': id,
              ...(parent !== undefined && parent !== null && parent !== -1n && { 'parent-snapshot-id': parent }),
              summary: options.snapshotSummary ?? {},
            },
          ],
        };
      },
    };
    await work(transaction);
    if (this.afterTransactionFailures.length > 0) throw this.afterTransactionFailures.shift();
  }
}

const tableIdentifier = { namespace: ['stream'], name: 'orders' };

test('fan-out retains lower offsets within an unordered batch and advances through skipped rows', async () => {
  const catalog = new MemoryIcebergCatalog();
  const table = new MemoryDeltaTable();
  const iceberg = new IcebergSinkAdapter(catalog, tableIdentifier, sourceInput);
  const delta = new DeltaSinkAdapter(table, sourceInput);
  const base = 9_007_199_254_740_993n;
  let calls = 0;
  const mapRecord = ({ offset }) => {
    calls++;
    return BigInt(offset) === base + 5n ? undefined : { id: String(offset) };
  };
  const sink = new KafkaLakehouseSink(sourceInput, [iceberg, delta].map((adapter) => ({ adapter, mapRecord })));
  const input = [
    record(0, base + 5n), record(1, base), record(0, base + 3n), record(0, base + 1n),
  ];
  const replay = { ...input[2], offset: String(base + 3n) };
  const first = await sink.processBatch([...input, replay], { readFrom: new Map([[0, base], [1, base]]) });
  assert.equal(calls, 8);
  assert.deepEqual(first.safeOffsets, new Map([[0, base + 6n], [1, base + 1n]]));
  const rows = [3n, 1n].map((offset) => ({ id: String(base + offset) }));
  assert.deepEqual(catalog.appendCalls[0].rows, [{ id: String(base) }, ...rows]);
  assert.deepEqual(table.state.rows, [...rows, { id: String(base) }]);

  const next = Object.freeze([
    input[1], record(0, base + 8n), record(1, base + 2n), record(0, base + 10n),
  ]);
  const second = await sink.processBatch(next, { readFrom: first.safeOffsets });
  assert.equal(calls, 14);
  assert.deepEqual(second.safeOffsets, new Map([[0, base + 11n], [1, base + 3n]]));
  assert.deepEqual(catalog.appendCalls[1].rows, [8n, 2n, 10n].map((offset) => ({ id: String(base + offset) })));
  assert.deepEqual(table.state.rows.slice(-3), [8n, 10n, 2n].map((offset) => ({ id: String(base + offset) })));
  await assert.rejects(sink.processBatch([...input, { ...replay, value: 'conflict' }]), /conflicting records/u);
  assert.equal(calls, 14);
});

test('fan-out orders async failures by input and quarantines shared failures at both sinks', async () => {
  const catalog = new MemoryIcebergCatalog();
  const table = new MemoryDeltaTable();
  const failures = [];
  const sink = new KafkaLakehouseSink(sourceInput, [
    {
      adapter: new IcebergSinkAdapter(catalog, tableIdentifier, sourceInput),
      mapRecord({ offset }) {
        if (offset === '0') {
          return new Promise((_, reject) => setImmediate(() => reject(new Error('late'))));
        }
        if (offset === '1') {
          throw new Error('early');
        }
        return Promise.resolve({ id: offset });
      },
    },
    {
      adapter: new DeltaSinkAdapter(table, sourceInput),
      mapRecord({ offset }) {
        if (offset === '1') {
          return Promise.reject(new Error('shared'));
        }
        return { id: offset };
      },
    },
  ], {
    mappingConcurrency: 3,
    onPoisonBatch(batch) {
      failures.push(...batch.failures.map(({ record, errors }) => [record.offset, errors.map((e) => e.message)]));
      return 'skip';
    },
  });
  const result = await sink.processBatch(['0', '1', '2'].map((offset) => record(0, offset)));
  assert.deepEqual(failures, [['0', ['late']], ['1', ['early', 'shared']]]);
  assert.deepEqual(catalog.appendCalls[0].rows, [{ id: '2' }]);
  assert.deepEqual(table.state.rows, [{ id: '2' }]);
  assert.equal(result.safeOffsets.get(0), 3n);
});

test('Iceberg keeps writes and checkpoints on the configured table when its identifier is reused', async () => {
  const catalog = new MemoryIcebergCatalog();
  const identifier = structuredClone(tableIdentifier);
  const sink = new IcebergSinkAdapter({
    transaction(id, work) {
      assert.deepEqual(id, tableIdentifier);
      return catalog.transaction(id, work);
    },
    loadTableMetadata(id) {
      assert.deepEqual(id, tableIdentifier);
      return catalog.loadTableMetadata(id);
    },
  }, identifier, sourceInput);
  const pending = sink.writeBatch([record()], [{ id: 1 }]);
  identifier.name = 'customers';
  identifier.namespace[0] = 'archive';
  assert.equal((await pending).insertedRows, 1);
  assert.equal((await sink.checkpoint()).nextOffsets.get(0), 1n);
});

function runnerSink(overrides = {}) {
  let source = { topic: 'orders', groupId: 'orders-group', topicIdentity: 'incarnation-1', sourceId: 'orders' };
  return {
    async resolveSource() { return source; },
    async checkpoints() { return new Map([['sink', checkpoint('sink')]]); },
    async processBatch(records) {
      const nextOffsets = new Map();
      for (const value of records) {
        const next = BigInt(value.offset) + 1n;
        if (next > (nextOffsets.get(value.partition) ?? 0n)) nextOffsets.set(value.partition, next);
      }
      const value = checkpoint('sink', nextOffsets);
      return {
        source,
        statuses: new Map([['sink', { sink: 'sink', confirmed: true, checkpoint: value }]]),
        targetOffsets: nextOffsets,
        safeOffsets: nextOffsets,
      };
    },
    setSource(value) { source = value; },
    ...overrides,
  };
}

class RunnerConsumer {
  constructor({ events, listenerReturn = true, cleanup = 'return' } = {}) {
    this.events = events;
    this.listenerReturn = listenerReturn;
    this.cleanup = cleanup;
    this.listeners = new Map();
    this.connectCalls = 0;
    this.disconnectCalls = 0;
    this.stopCalls = 0;
    this.commits = [];
    this.seeks = [];
    this.runImpl = async () => {};
  }
  async connect() { this.connectCalls += 1; }
  async subscribe() {}
  async run(options) { return this.runImpl(options); }
  async commitOffsets(offsets) { this.commits.push(offsets); }
  seek(options) { this.seeks.push(options); }
  async stop() { this.stopCalls += 1; }
  async disconnect() { this.disconnectCalls += 1; }
  on(event, listener) {
    const listeners = this.listeners.get(event) ?? [];
    listeners.push(listener);
    this.listeners.set(event, listeners);
    if (!this.listenerReturn) return undefined;
    return () => this.removeListener(event, listener);
  }
  off(event, listener) { this.removeListener(event, listener); }
  removeListener(event, listener) {
    this.listeners.set(event, (this.listeners.get(event) ?? []).filter((value) => value !== listener));
  }
  async emit(event, value) {
    for (const listener of this.listeners.get(event) ?? []) await listener(value);
  }
}

function eachBatchPayload({ topic = 'orders', partition = 0, offset = '0', fetchedOffset, running = true, stale = false, message = {} } = {}) {
  return {
    batch: {
      topic,
      partition,
      ...(fetchedOffset !== undefined && { fetchedOffset }),
      messages: [{ offset, value: Buffer.from('value'), ...message }],
    },
    isRunning: () => running,
    isStale: () => stale,
    resolveOffset() {},
    async heartbeat() {},
  };
}

test('KafkaJS runner rejects invalid batch offsets before writing or committing', async () => {
  for (const [offsets, fetchedOffset] of [
    [['0', '2', '1'], '0'],
    [['0', '0'], '0'],
    [['0', '-1'], '0'],
    [['1', '2'], '2'],
  ]) {
    const consumer = new RunnerConsumer();
    consumer.stop = undefined;
    let writes = 0;
    const sink = runnerSink({ async processBatch() { writes += 1; } });
    consumer.runImpl = async ({ eachBatch }) => {
      const payload = eachBatchPayload({ fetchedOffset });
      payload.batch.messages = offsets.map((offset) => ({ offset, value: 'value' }));
      await eachBatch(payload);
    };
    await assert.rejects(runKafkaJsSink(consumer, sink, { maxBatchWaitMs: 0 }),
      { code: 'INVALID_ARGUMENT' });
    assert.equal(writes, 0);
    assert.deepEqual(consumer.commits, []);
  }
});

test('KafkaJS runner accepts ordered offsets with gaps', async () => {
  const consumer = new RunnerConsumer();
  consumer.stop = undefined;
  const sink = runnerSink();
  const processBatch = sink.processBatch.bind(sink);
  let received;
  sink.processBatch = async (records) => {
    received = records.map(({ offset }) => offset);
    return processBatch(records);
  };
  consumer.runImpl = async ({ eachBatch }) => {
    const payload = eachBatchPayload({ fetchedOffset: '0' });
    payload.batch.messages = ['0', '3'].map((offset) => ({ offset, value: 'value' }));
    await eachBatch(payload);
  };
  await runKafkaJsSink(consumer, sink, { maxBatchWaitMs: 0 });
  assert.deepEqual(received, ['0', '3']);
});

test('coordinator validates configuration and checkpoint failures', async () => {
  assert.throws(() => new KafkaLakehouseSink(sourceInput, []), (error) => error.code === 'INVALID_ARGUMENT');
  const adapter = {
    name: 'same',
    async checkpoint() { return checkpoint(this.name); },
    async writeBatch(records) {
      return { checkpoint: checkpoint('same', new Map([[0, 1n]])), insertedRows: records.length, commitId: 'c' };
    },
  };
  assert.throws(() => new KafkaLakehouseSink(sourceInput, [
    { adapter, mapRecord: () => ({}) }, { adapter, mapRecord: () => ({}) },
  ]), (error) => error.code === 'INVALID_ARGUMENT');
  assert.throws(() => new KafkaLakehouseSink(sourceInput, [{ adapter, mapRecord: () => ({}) }], -1n),
    (error) => error.code === 'INVALID_ARGUMENT');
  const coordinator = new KafkaLakehouseSink(sourceInput, [{ adapter, mapRecord: () => ({}) }]);
  const emptyBatch = await coordinator.processBatch([]);
  assert.equal(emptyBatch.statuses.get('same').confirmed, true);
  assert.equal(emptyBatch.statuses.get('same').insertedRows, 0);
  await assert.rejects(coordinator.processBatch([record(0, '0', 'other')]), (error) => error.code === 'INVALID_ARGUMENT');
  assert.deepEqual([...await coordinator.checkpoints()].map(([name]) => name), ['same']);

  const healthy = { ...adapter, name: 'healthy' };
  const failed = {
    ...adapter,
    name: 'failed',
    async checkpoint() { throw new Error('checkpoint unavailable'); },
  };
  const broken = new KafkaLakehouseSink(sourceInput, [
    { adapter: healthy, mapRecord: () => ({}) }, { adapter: failed, mapRecord: () => ({}) },
  ]);
  await assert.rejects(broken.processBatch([record()]), (error) => {
    assert.ok(error instanceof SinkFanoutError);
    assert.equal(error.statuses.get('healthy').confirmed, false);
    assert.ok(error.statuses.get('failed').error instanceof Error);
    return true;
  });
  const fanout = new SinkFanoutError(new Map([
    ['a', { sink: 'a', confirmed: false }], ['b', { sink: 'b', confirmed: true }],
  ]), { cause: new Error('cause') });
  assert.equal(fanout.name, 'SinkFanoutError');
  assert.match(fanout.message, /a/u);
  assert.equal(fanout.cause.message, 'cause');
});

test('coordinator fences a writer behind the current sink epoch', async () => {
  let mappings = 0;
  const adapter = {
    name: 'fenced',
    async checkpoint() { return checkpoint('fenced', new Map(), { writerEpoch: 2n }); },
    async writeBatch() { assert.fail('a fenced writer must not write'); },
  };
  const coordinator = new KafkaLakehouseSink(sourceInput, [{
    adapter,
    mapRecord() { mappings += 1; return {}; },
  }], { writerEpoch: 1n });

  await assert.rejects(coordinator.processBatch([record()]), (error) => {
    assert.ok(error instanceof SinkFanoutError);
    assert.equal(error.statuses.get('fenced').confirmed, false);
    assert.equal(error.statuses.get('fenced').error.code, 'WRITER_FENCED');
    return true;
  });
  assert.equal(mappings, 0);
});

test('coordinator handles mapping decisions and post-write checkpoint outcomes', async () => {
  let writes = 0;
  const adapter = {
    name: 'sink',
    async checkpoint() { return checkpoint(this.name); },
    async writeBatch(records, rows) {
      writes += 1;
      if (writes === 1) return { checkpoint: checkpoint('sink'), insertedRows: 0, commitId: 'incomplete' };
      assert.ok(rows.every((row) => row === SKIPPED_ROW));
      return { checkpoint: checkpoint('sink', new Map([[0, 1n]])), insertedRows: 0, commitId: 'skip' };
    },
  };
  const coordinator = new KafkaLakehouseSink(sourceInput, [{ adapter, mapRecord: () => ({}) }], {
    onPoisonBatch: () => 'skip',
  });
  const result = await coordinator.processBatch([record()]);
  assert.equal(writes, 2);
  assert.equal(result.safeOffsets.get(0), 1n);

  const mappingError = new Error('cannot map');
  const mapSink = new KafkaLakehouseSink(sourceInput, [{
    adapter: { ...adapter, name: 'mapper' },
    mapRecord() { throw mappingError; },
  }]);
  await assert.rejects(mapSink.processBatch([record()]), (error) => error instanceof SinkFanoutError);

  const throwingDecision = new KafkaLakehouseSink(sourceInput, [{
    adapter: { ...adapter, name: 'decision' }, mapRecord() { throw mappingError; },
  }], { onPoisonBatch() { throw new Error('decision failed'); } });
  await assert.rejects(throwingDecision.processBatch([record()]), (error) => {
    assert.ok(error instanceof SinkFanoutError);
    assert.equal(error.cause.message, 'decision failed');
    return true;
  });

  let refreshFails = false;
  const writeFails = new KafkaLakehouseSink(sourceInput, [{
    adapter: {
      name: 'writer',
      async checkpoint() {
        if (refreshFails) throw new Error('refresh failed');
        return checkpoint('writer');
      },
      async writeBatch() { refreshFails = true; throw new Error('write failed'); },
    },
    mapRecord: () => ({}),
  }]);
  await assert.rejects(writeFails.processBatch([record()]), (error) => {
    assert.ok(error instanceof SinkFanoutError);
    assert.ok(error.statuses.get('writer').error instanceof Error);
    return true;
  });

  const rejectedDecision = new KafkaLakehouseSink(sourceInput, [{
    adapter: {
      name: 'incomplete',
      async checkpoint() { return checkpoint('incomplete'); },
      async writeBatch() { return { checkpoint: checkpoint('incomplete'), insertedRows: 0, commitId: 'c' }; },
    },
    mapRecord: () => ({}),
  }], { onPoisonBatch() { throw new Error('write decision failed'); } });
  await assert.rejects(rejectedDecision.processBatch([record()]), (error) => {
    assert.ok(error instanceof SinkFanoutError);
    assert.equal(error.cause.message, 'write decision failed');
    return true;
  });
});

test('a row mapper can skip a record and advance the checkpoint', async () => {
  let writtenRows;
  const adapter = {
    name: 'filtering',
    async checkpoint() { return checkpoint('filtering'); },
    async writeBatch(records, rows) {
      writtenRows = rows;
      return {
        checkpoint: checkpoint('filtering', new Map([
          [records[0].partition, BigInt(records[0].offset) + 1n],
        ])),
        insertedRows: rows.filter((row) => row !== SKIPPED_ROW).length,
        commitId: 'filtered',
      };
    },
  };
  const coordinator = new KafkaLakehouseSink(sourceInput, [{
    adapter,
    mapRecord: () => undefined,
  }]);

  const result = await coordinator.processBatch([record(0, '7')], { readFrom: new Map([[0, 7n]]) });

  assert.deepEqual(writtenRows, [SKIPPED_ROW]);
  assert.equal(result.statuses.get('filtering').insertedRows, 0);
  assert.equal(result.safeOffsets.get(0), 8n);
});

test('coordinator avoids mapping and writing batches already durable at every sink', async () => {
  let mappings = 0;
  let writes = 0;
  const adapter = (name) => ({
    name,
    async checkpoint() { return checkpoint(name); },
    async writeBatch() { writes += 1; throw new Error('durable replay must not write'); },
  });
  const coordinator = new KafkaLakehouseSink(sourceInput, [
    { adapter: adapter('first'), mapRecord() { mappings += 1; return {}; } },
    { adapter: adapter('second'), mapRecord() { mappings += 1; return {}; } },
  ]);
  const source = await coordinator.resolveSource();
  const checkpoints = new Map([
    ['first', checkpoint('first', new Map([[0, 2n]]))],
    ['second', checkpoint('second', new Map([[0, 3n]]))],
  ]);
  const result = await coordinator.processBatch([record(0, '0'), record(0, '1')], { source, checkpoints });
  assert.equal(mappings, 0);
  assert.equal(writes, 0);
  assert.equal(result.statuses.get('first').confirmed, true);
  assert.equal(result.statuses.get('second').confirmed, true);
  assert.equal(result.statuses.get('first').insertedRows, 0);
  assert.equal(result.statuses.get('second').insertedRows, 0);
  assert.equal(result.safeOffsets.get(0), 2n);
});

test('coordinator skips mapping records already durable at one sink', async () => {
  const mapped = [];
  const written = [];
  const adapter = (name) => ({
    name,
    async checkpoint() { return checkpoint(name); },
    async writeBatch(records, rows) {
      written.push([name, rows]);
      return {
        checkpoint: checkpoint(name, new Map([[0, 2n]])),
        insertedRows: rows.filter((row) => row !== SKIPPED_ROW).length,
        commitId: name,
      };
    },
  });
  const coordinator = new KafkaLakehouseSink(sourceInput, [
    { adapter: adapter('ahead'), mapRecord(recordValue) { mapped.push(`ahead:${recordValue.offset}`); return {}; } },
    { adapter: adapter('behind'), mapRecord(recordValue) { mapped.push(`behind:${recordValue.offset}`); return {}; } },
  ]);
  const source = await coordinator.resolveSource();
  const checkpoints = new Map([
    ['ahead', checkpoint('ahead', new Map([[0, 2n]]))],
    ['behind', checkpoint('behind')],
  ]);
  const result = await coordinator.processBatch([record(0, '0'), record(0, '1')], { source, checkpoints });
  assert.deepEqual(mapped, ['behind:0', 'behind:1']);
  assert.deepEqual(written.map(([name, rows]) => [name, rows.map((row) => row === SKIPPED_ROW)]), [
    ['ahead', [true, true]],
    ['behind', [false, false]],
  ]);
  assert.equal(result.safeOffsets.get(0), 2n);
});

for (const name of ['iceberg', 'delta']) {
  test(`fanout stops when the ${name} checkpoint rolls back during a conflict retry`, async () => {
    const catalog = new MemoryIcebergCatalog();
    const table = new MemoryDeltaTable();
    const iceberg = new IcebergSinkAdapter(catalog, tableIdentifier, sourceInput);
    const delta = new DeltaSinkAdapter(table, sourceInput);
    const records = [record(), record(0, '1')];
    const mapRecord = ({ offset }) => ({ offset });
    let decisions = 0;
    const sink = new KafkaLakehouseSink(sourceInput, [
      { adapter: iceberg, mapRecord }, { adapter: delta, mapRecord },
    ], { onPoisonBatch() { decisions++; return 'skip'; } });

    // One sink is ahead, so the coordinator skips mapping offset 0 for it.
    const ahead = name === 'iceberg' ? iceberg : delta;
    await ahead.writeBatch([records[0]], [mapRecord(records[0])]);
    catalog.appendCalls.length = 0;
    if (name === 'iceberg') {
      catalog.transaction = async () => {
        delete catalog.transaction;
        catalog.metadata = new MemoryIcebergCatalog().metadata;
        throw Object.assign(new Error('rollback'), { code: 'COMMIT_CONFLICT' });
      };
    } else {
      table.append = async () => {
        delete table.append;
        table.state = new MemoryDeltaTable().state;
        throw Object.assign(new Error('rollback'), { code: 'DELTA_COMMIT_CONFLICT' });
      };
    }

    await assert.rejects(sink.processBatch(records), (error) => {
      assert.ok(error instanceof SinkFanoutError);
      assert.equal(error.statuses.get(name).error.code, 'OFFSET_REGRESSION');
      assert.equal(resolveDestinationRetry({ shouldRetry: () => true }).shouldRetry(error), false);
      return true;
    });
    assert.equal(decisions, 0);
    if (name === 'iceberg') await assert.rejects(ahead.checkpoint(), { code: 'OFFSET_REGRESSION' });
    else assert.equal((await ahead.checkpoint()).nextOffsets.size, 0);
    assert.equal(name === 'iceberg' ? catalog.appendCalls.length : table.state.rows.length, 0);

    const resumed = new KafkaLakehouseSink(sourceInput, [
      { adapter: new IcebergSinkAdapter(catalog, tableIdentifier, sourceInput), mapRecord },
      { adapter: delta, mapRecord },
    ]);
    assert.equal((await resumed.checkpoints()).get(name).nextOffsets.size, 0);
    const replay = await resumed.processBatch(records);
    assert.equal(replay.safeOffsets.get(0), 2n);
    assert.deepEqual(table.state.rows, records.map(mapRecord));
    assert.deepEqual(catalog.appendCalls.flatMap(({ rows }) => rows), records.map(mapRecord));
  });
}

test('fanout rejects an Iceberg cherry-pick that disappears during mapping', async () => {
  const key = icebergCheckpointKey(await resolveSource(sourceInput));
  const catalog = new MemoryIcebergCatalog({
    'current-snapshot-id': 1n,
    snapshots: [{ 'snapshot-id': 1n, summary: {
      [key]: persisted({ pendingOffsets: [[0, '1', '2']] }),
    } }],
  });
  const adapter = new IcebergSinkAdapter(catalog, tableIdentifier, sourceInput);
  const sink = new KafkaLakehouseSink(sourceInput, [{
    adapter,
    mapRecord({ offset }) {
      assert.equal(offset, '0');
      catalog.metadata = new MemoryIcebergCatalog().metadata;
      return { offset };
    },
  }]);
  await assert.rejects(sink.processBatch([record(), record(0, '1')]),
    error => error.statuses.get(adapter.name).error.code === 'OFFSET_REGRESSION');
  assert.deepEqual(catalog.appendCalls, []);
});

test('coordinator skips a poison record across sinks after explicit approval', async () => {
  const records = Array.from({ length: 11 }, (_, index) => record(0, index));
  const writes = [];
  const adapter = (name) => ({
    name,
    async checkpoint() { return checkpoint(name); },
    async writeBatch(batch, rows) {
      writes.push([name, batch, rows]);
      return {
        checkpoint: checkpoint(name, new Map([[0, 11n]])),
        insertedRows: rows.filter((row) => row !== SKIPPED_ROW).length,
        commitId: name,
      };
    },
  });
  let callbackInput;
  const coordinator = new KafkaLakehouseSink(sourceInput, [
    {
      adapter: adapter('broken'),
      mapRecord(entry) {
        if (BigInt(entry.offset) === 10n) throw new Error('invalid row for sink one');
        return { id: entry.offset };
      },
    },
    {
      adapter: adapter('healthy'),
      mapRecord(entry) {
        if (BigInt(entry.offset) === 10n) throw new Error('invalid row for sink two');
        return { id: entry.offset };
      },
    },
  ], {
    onPoisonBatch(input) { callbackInput = input; return 'skip'; },
  });
  const result = await coordinator.processBatch(records);
  assert.deepEqual(callbackInput.records.map(({ offset }) => String(offset)), ['10']);
  assert.equal(callbackInput.batchRecords.length, 11);
  assert.equal(callbackInput.failures.length, 1);
  assert.deepEqual(callbackInput.failures[0].sinks, ['broken', 'healthy']);
  assert.equal(callbackInput.failures[0].errors.length, 2);
  assert.deepEqual(writes.map(([name, batch, rows]) => [
    name,
    batch.length,
    rows.slice(0, 10).every((row) => row !== SKIPPED_ROW),
    rows[10] === SKIPPED_ROW,
  ]), [
    ['broken', 11, true, true], ['healthy', 11, true, true],
  ]);
  assert.equal(result.safeOffsets.get(0), 11n);
});

test('coordinator reports a fallback error when a sink rejects without a reason', async () => {
  const coordinator = new KafkaLakehouseSink(sourceInput, [{
    adapter: {
      name: 'sink',
      async checkpoint() { return checkpoint('sink'); },
      async writeBatch() { throw undefined; },
    },
    mapRecord: () => ({}),
  }]);
  await assert.rejects(coordinator.processBatch([record()]), (error) => {
    assert.ok(error instanceof SinkFanoutError);
    return true;
  });
});

test('Delta sink validates table state, retries conflicts, and deduplicates markers', async () => {
  assert.throws(() => new DeltaSinkAdapter(new MemoryDeltaTable(), sourceInput, { name: '  ' }),
    (error) => error.code === 'INVALID_ARGUMENT');
  assert.throws(() => new DeltaSinkAdapter(new MemoryDeltaTable(), sourceInput, { conflictRetries: -1 }),
    (error) => error.code === 'INVALID_ARGUMENT');
  assert.throws(() => new DeltaSinkAdapter(new MemoryDeltaTable(), sourceInput, { conflictRetries: 0.5 }),
    (error) => error.code === 'INVALID_ARGUMENT');

  const oldTable = new MemoryDeltaTable({ version: 1n, rows: [{ id: 1 }] });
  await assert.rejects(new DeltaSinkAdapter(oldTable, sourceInput).checkpoint(),
    (error) => error.code === 'UNINITIALIZED_TABLE');
  await assert.rejects(new DeltaSinkAdapter(oldTable, sourceInput).writeBatch([record()], [{}]),
    (error) => error.code === 'UNINITIALIZED_TABLE');
  assert.equal((await new DeltaSinkAdapter(oldTable, sourceInput, { initialization: 'allow-existing' }).checkpoint()).initialized,
    false);
  const retentionTable = new MemoryDeltaTable({
    metadata: { configuration: { 'delta.setTransactionRetentionDuration': 'interval' } },
  });
  await assert.rejects(new DeltaSinkAdapter(retentionTable, sourceInput).checkpoint(),
    (error) => error.code === 'DELTA_TRANSACTION_RETENTION');
  const tableWithoutFiles = {
    version: 0n,
    async latest() { return this; },
    transactionVersions() { return new Map(); },
  };
  assert.equal((await new DeltaSinkAdapter(tableWithoutFiles, sourceInput).checkpoint()).initialized, false);

  const source = await resolveSource(sourceInput);
  const fencedTable = new MemoryDeltaTable();
  const successor = new DeltaSinkAdapter(fencedTable, sourceInput);
  await successor.writeBatch([record(0, '0')], [{}], 5n);
  await assert.rejects(successor.writeBatch([record(0, '1')], [{}], 4n),
    (error) => error.code === 'WRITER_FENCED');
  let topicIdentity = sourceInput.topicIdentity;
  const changingSource = { ...sourceInput, topicIdentity: () => topicIdentity };
  const resetTable = new MemoryDeltaTable();
  const original = new DeltaSinkAdapter(resetTable, changingSource);
  await original.writeBatch([record(0, '0')], [{}], 1n);
  topicIdentity = 'incarnation-2';
  await assert.rejects(original.checkpoint(), (error) => error.code === 'TOPIC_RECREATED');
  const approved = new DeltaSinkAdapter(resetTable, changingSource, {
    acceptTopicReset: async (previous, current) =>
      previous === 'incarnation-1' && current === 'incarnation-2',
  });
  const resetCheckpoint = await approved.checkpoint();
  assert.equal(resetCheckpoint.topicIdentity, topicIdentity);
  assert.equal(resetCheckpoint.nextOffsets.size, 0);
  await approved.writeBatch([record(0, '0')], [{}], 1n);
  assert.equal(resetTable.state.rows.length, 2);

  const conflict = Object.assign(new Error('commit conflict'), { code: 'DELTA_COMMIT_CONFLICT' });
  const table = new MemoryDeltaTable({ failures: [conflict] });
  const sink = new DeltaSinkAdapter(table, sourceInput, { conflictRetries: 1 });
  const result = await sink.writeBatch([record(1, '2'), record(0, '3')], [{ p: 1 }, { p: 0 }], 2n);
  assert.deepEqual([...result.checkpoint.nextOffsets], [[0, 4n], [1, 3n]]);
  assert.deepEqual(table.state.rows, [{ p: 0 }, { p: 1 }]);
  const replay = await sink.writeBatch([record(0, '3')], [{ p: 0 }], 2n);
  assert.equal(replay.insertedRows, 0);
  assert.equal(replay.checkpoint.nextOffsets.get(0), 4n);
  assert.equal(table.state.rows.length, 2);

  const descendingTable = new MemoryDeltaTable();
  const descendingSink = new DeltaSinkAdapter(descendingTable, sourceInput);
  const descending = await descendingSink.writeBatch(
    [record(0, '1'), record(0, '0')], [{ id: 1 }, { id: 0 }], 1n,
  );
  assert.equal(descending.checkpoint.nextOffsets.get(0), 2n);

  const failedSink = new DeltaSinkAdapter(
    new MemoryDeltaTable({ failures: [new Error('commit failed')] }),
    sourceInput,
  );
  await assert.rejects(failedSink.writeBatch([record()], [{}]), /commit failed/u);

  const skippedTable = new MemoryDeltaTable();
  const skippedSink = new DeltaSinkAdapter(skippedTable, sourceInput);
  const skipped = await skippedSink.writeBatch([record()], [SKIPPED_ROW]);
  assert.equal(skipped.insertedRows, 0);
  assert.equal(skipped.checkpoint.nextOffsets.get(0), 1n);
  await skippedSink.writeBatch([], []);

  const markerId = deltaAppId(source, 3n, 1);
  const identityTable = new MemoryDeltaTable({
    transactions: new Map([[markerId, 5n], [deltaAppId({ ...source, topicIdentity: 'other' }, 7n, 2), 6n]]),
  });
  const identityCheckpoint = await new DeltaSinkAdapter(identityTable, sourceInput).checkpoint();
  assert.equal(identityCheckpoint.nextOffsets.get(1), 5n);
  assert.equal(identityCheckpoint.writerEpoch, 7n);
  const malformedMarker = new MemoryDeltaTable({
    transactions: new Map([[`${deltaSourcePrefix(source)}not-a-marker`, 2n]]),
  });
  assert.equal((await new DeltaSinkAdapter(malformedMarker, sourceInput).checkpoint()).initialized, false);
});

test('a cached Delta replay checks table identity, progress and writer epoch before confirming', async () => {
  const table = new MemoryDeltaTable({ metadata: { id: 'original' } });
  const adapter = new DeltaSinkAdapter(table, sourceInput);
  let mappings = 0;
  const sink = new KafkaLakehouseSink(sourceInput, [{
    adapter, mapRecord() { mappings++; return {}; },
  }]);
  const records = [record()];
  await sink.processBatch(records);
  const checkpoints = await sink.checkpoints();
  const replay = await sink.processBatch(records, { checkpoints });
  assert.equal(replay.safeOffsets.get(0), 1n);
  assert.equal(replay.statuses.get(adapter.name).insertedRows, 0);

  const fails = (code) => (error) => error instanceof SinkFanoutError &&
    error.statuses.get(adapter.name).error.code === code;
  table.state.metadata = { id: 'replacement' };
  await assert.rejects(sink.processBatch(records, { checkpoints }), fails('TABLE_REPLACED'));
  table.state.metadata = { id: 'original' };
  await adapter.writeBatch([record(0, '1')], [{}], 1n);
  await assert.rejects(sink.processBatch(records, { checkpoints }), fails('WRITER_FENCED'));
  assert.equal(mappings, 1);
  assert.equal(table.state.rows.length, 2);
});

test('a successor taking over during mapping fences the old writer before quarantine or retry', async () => {
  const table = new MemoryDeltaTable({ metadata: { id: 'original' } });
  const adapter = new DeltaSinkAdapter(table, sourceInput);
  const successor = new DeltaSinkAdapter(table, sourceInput);
  let decisions = 0;
  const sink = new KafkaLakehouseSink(sourceInput, [{
    adapter,
    async mapRecord() {
      await successor.writeBatch([record(1)], [{ id: 1 }], 2n);
      return { id: 0 };
    },
  }], { onPoisonBatch() { decisions++; return 'skip'; } });
  const retry = resolveDestinationRetry({ shouldRetry: () => true });
  await assert.rejects(sink.processBatch([record()]), (error) => {
    assert.ok(error instanceof SinkFanoutError);
    assert.equal(error.statuses.get(adapter.name).error.code, 'WRITER_FENCED');
    assert.equal(decisions, 0);
    assert.equal(retry.shouldRetry(error), false);
    return true;
  });
  assert.deepEqual(table.state.rows, [{ id: 1 }]);
});

for (const uncertain of [false, true]) {
  test('Iceberg guards all partitions after ' + (uncertain ? 'verification' : 'commit'), async () => {
    const catalog = new MemoryIcebergCatalog();
    const adapter = new IcebergSinkAdapter(catalog, tableIdentifier, sourceInput);
    await adapter.writeBatch([record()], [{}]);
    const original = catalog.metadata;
    if (uncertain) catalog.afterTransactionFailures.push({ code: 'COMMIT_STATE_UNKNOWN' });
    const result = await adapter.writeBatch([record(1, '7')], [{}]);
    result.checkpoint.nextOffsets.clear();
    catalog.metadata = original;
    await assert.rejects(adapter.writeBatch([record(0, '1')], [{}]), { code: 'OFFSET_REGRESSION' });
    await assert.rejects(adapter.checkpoint(), { code: 'OFFSET_REGRESSION' });
    assert.equal(catalog.appendCalls.length, 2);
  });
}

test('Iceberg keeps independent progress for each source and approved topic incarnation', async () => {
  const catalog = new MemoryIcebergCatalog();
  const adapter = new IcebergSinkAdapter(catalog, tableIdentifier, sourceInput, {
    acceptTopicReset: () => true, initialization: 'allow-existing',
  });
  await adapter.writeBatch([record(0, '5')], [{}]);
  const other = await resolveSource({ ...sourceInput, sourceId: 'other' });
  await adapter.writeBatch([record()], [{}], 0n, other);
  const original = catalog.metadata;
  const replacement = await resolveSource({ ...sourceInput, topicIdentity: 'incarnation-2' });
  assert.equal((await adapter.checkpoint(replacement)).nextOffsets.size, 0);
  await adapter.writeBatch([record()], [{}], 0n, replacement);
  assert.equal((await adapter.checkpoint(other)).nextOffsets.get(0), 1n);
  catalog.metadata = original;
  await assert.rejects(adapter.checkpoint(replacement), { code: 'OFFSET_REGRESSION' });
  assert.equal((await adapter.checkpoint()).nextOffsets.get(0), 6n);
});

test('a restored checkpoint with identical offsets preserves the live Iceberg writer fence', async () => {
  const catalog = new MemoryIcebergCatalog();
  const adapter = new IcebergSinkAdapter(catalog, tableIdentifier, sourceInput);
  await adapter.writeBatch([record()], [{}], 9n);
  const backup = new MemoryIcebergCatalog();
  await new IcebergSinkAdapter(backup, tableIdentifier, sourceInput).writeBatch([record()], [{}], 3n);
  catalog.metadata = backup.metadata;
  await assert.rejects(adapter.writeBatch([record(0, '1')], [{}], 3n), { code: 'WRITER_FENCED' });
  assert.equal(catalog.appendCalls.length, 1);
});

test('Iceberg preserves observed cherry-picks until the contiguous checkpoint covers them', async () => {
  const key = icebergCheckpointKey(await resolveSource(sourceInput));
  const metadata = (offset, ranges) => ({
    'current-snapshot-id': 1n,
    snapshots: [{ 'snapshot-id': 1n, summary: {
      [key]: persisted({ nextOffsets: { 0: String(offset) }, pendingOffsets: ranges }),
    } }],
  });
  const catalog = new MemoryIcebergCatalog(metadata(1, [[0, '3', '7'], [0, '9', '15']]));
  const adapter = new IcebergSinkAdapter(catalog, tableIdentifier, sourceInput);
  const observed = await adapter.checkpoint();
  observed.pickedOffsets.get(0)[0].nextOffset = 4n;
  observed.pickedOffsets.delete(0);
  for (const ranges of [
    [[0, '3', '4'], [0, '5', '7'], [0, '9', '15']],
    [[0, '3', '7'], [0, '9', '14']],
    [[0, '3', '7'], [0, '10', '15']],
  ]) {
    catalog.metadata = metadata(1, ranges);
    await assert.rejects(adapter.writeBatch([record(1)], [{}]), { code: 'OFFSET_REGRESSION' });
  }
  assert.equal(catalog.appendCalls.length, 0);
  catalog.metadata = metadata(1, [[0, '2', '7'], [0, '9', '16']]);
  await adapter.checkpoint();
  catalog.metadata = metadata(7, [[0, '9', '16']]);
  await adapter.checkpoint();
  catalog.metadata = metadata(16, []);
  assert.equal((await adapter.checkpoint()).nextOffsets.get(0), 16n);
});

test('a fresh Iceberg writer validates cached cherry-picks on replay and before staging', async () => {
  const key = icebergCheckpointKey(await resolveSource(sourceInput));
  const catalog = new MemoryIcebergCatalog({
    'current-snapshot-id': 1n,
    snapshots: [{ 'snapshot-id': 1n, summary: { [key]: persisted({ nextOffsets: { 0: '1' } }) } }],
  });
  const previous = checkpoint('iceberg', new Map([[0, 1n]]), {
    pickedOffsets: indexOffsetRanges([[1, '9223372036854775800', '9223372036854775807']]),
  });
  const checkpoints = new Map([['iceberg', previous]]);
  const adapter = new IcebergSinkAdapter(catalog, tableIdentifier, sourceInput);
  const sink = new KafkaLakehouseSink(sourceInput, [{ adapter, mapRecord: () => ({}) }]);
  for (const offset of ['0', '1']) {
    await assert.rejects(sink.processBatch([record(0, offset)], { checkpoints }),
      error => error.statuses.get('iceberg').error.code === 'OFFSET_REGRESSION');
  }
  assert.equal(catalog.appendCalls.length, 0);
});

test('an aborted Iceberg draft leaves the same adapter ready to retry', async () => {
  const catalog = new MemoryIcebergCatalog();
  const adapter = new IcebergSinkAdapter(catalog, tableIdentifier, sourceInput);
  await adapter.writeBatch([record()], [{}]);
  const committed = catalog.metadata;
  catalog.transaction = async (id, work) => {
    delete catalog.transaction;
    await catalog.transaction(id, work);
    catalog.metadata = committed;
    throw { code: 'COMMIT_STATE_UNKNOWN' };
  };
  await assert.rejects(adapter.writeBatch([record(0, '1')], [{}]), { code: 'COMMIT_STATE_UNKNOWN' });
  assert.equal((await adapter.checkpoint()).nextOffsets.get(0), 1n);
  assert.equal((await adapter.writeBatch([record(0, '1')], [{}])).insertedRows, 1);
});

test('a same-ID Delta restore pauses the live stream until a fresh adapter replays it', async () => {
  const table = new MemoryDeltaTable({ metadata: { id: 'original' } });
  const adapter = new DeltaSinkAdapter(table, sourceInput);
  await adapter.writeBatch([record()], [{ id: 0 }]);
  const backup = structuredClone(table.state);
  const second = await adapter.writeBatch([record(0, '1')], [{ id: 1 }]);
  second.checkpoint.nextOffsets.clear();
  table.state = backup;
  const regression = { code: 'OFFSET_REGRESSION' };
  await assert.rejects(adapter.checkpoint(), regression);
  await assert.rejects(adapter.writeBatch([record(1, '0')], [{}]), regression);
  assert.deepEqual(table.state.rows, [{ id: 0 }]);
  const restored = new DeltaSinkAdapter(table, sourceInput);
  const replay = await restored.writeBatch([record(), record(0, '1')], [{ id: 0 }, { id: 1 }]);
  assert.equal(replay.insertedRows, 1);
  assert.deepEqual(table.state.rows, [{ id: 0 }, { id: 1 }]);
});

test('a same-ID Delta restore cannot lower a live or cached writer epoch at unchanged offsets', async () => {
  const source = await resolveSource(sourceInput);
  const table = new MemoryDeltaTable({ metadata: { id: 'original' } });
  const live = new DeltaSinkAdapter(table, sourceInput);
  const { checkpoint } = await live.writeBatch([record()], [{ id: 0 }], 9n);
  table.state.transactions = new Map([[deltaAppId(source, 3n, 0), 1n]]);
  const fenced = { code: 'WRITER_FENCED' };
  await assert.rejects(live.writeBatch([record(1)], [{}], 3n), fenced);
  await assert.rejects(live.checkpoint(), fenced);

  const fresh = new DeltaSinkAdapter(table, sourceInput);
  const sink = new KafkaLakehouseSink(sourceInput, [{ adapter: fresh, mapRecord: () => ({}) }], 9n);
  const checkpoints = new Map([[fresh.name, checkpoint]]);
  await assert.rejects(sink.processBatch([record(1)], { checkpoints }),
    error => error.statuses.get('delta').error.code === 'WRITER_FENCED');
  assert.deepEqual(table.state.rows, [{ id: 0 }]);
  assert.equal((await fresh.writeBatch([record(1)], [{ id: 1 }], 9n)).insertedRows, 1);
});

test('Delta verifies the submitted epoch before publishing another partition or confirming the batch', async () => {
  const source = await resolveSource(sourceInput);
  for (const records of [[record()], [record(), record(1)]]) {
    const table = new MemoryDeltaTable({ metadata: { id: 'original' } });
    let appends = 0;
    table.append = async () => {
      appends++;
      table.state.transactions.set(deltaAppId(source, 3n, 0), 1n);
      return table;
    };
    const adapter = new DeltaSinkAdapter(table, sourceInput);
    await assert.rejects(adapter.writeBatch(records, records.map(() => ({})), 9n), { code: 'WRITER_FENCED' });
    assert.equal(appends, 1);
  }
});

test('a missing Delta append marker blocks the next partition and the final acknowledgement', async () => {
  for (const records of [[record()], [record(), record(1)]]) {
    const table = new MemoryDeltaTable({ metadata: { id: 'original' } });
    let writes = 0;
    table.append = async () => { writes++; return table; };
    const adapter = new DeltaSinkAdapter(table, sourceInput);
    await assert.rejects(adapter.writeBatch(records, records.map(() => ({}))), { code: 'OFFSET_REGRESSION' });
    assert.equal(writes, 1);
  }
});

test('refreshing one cached partition also checks the other partition before mapping', async () => {
  const table = new MemoryDeltaTable();
  const adapter = new DeltaSinkAdapter(table, sourceInput);
  await adapter.writeBatch([record(), record(1, '0')], [{}, {}]);
  const sink = new KafkaLakehouseSink(sourceInput, [{
    adapter, mapRecord() { assert.fail('refresh must stop before mapping'); },
  }]);
  const checkpoints = await sink.checkpoints();
  checkpoints.get(adapter.name).nextOffsets.set(1, 5n);
  await assert.rejects(sink.processBatch([record(), record(1, '5')], { checkpoints }), (error) =>
    error instanceof SinkFanoutError && error.statuses.get(adapter.name).error.code === 'OFFSET_REGRESSION');
  assert.equal(table.state.rows.length, 2);
});

test('Delta checks cached progress on every partition even when only another one has new rows', async () => {
  const table = new MemoryDeltaTable({ metadata: { id: 'original' } });
  const writer = new DeltaSinkAdapter(table, sourceInput);
  await writer.writeBatch([record()], [{ id: 0 }]);
  const backup = structuredClone(table.state);
  const { checkpoint } = await writer.writeBatch([record(0, '1')], [{ id: 1 }]);
  table.state = backup;
  const adapter = new DeltaSinkAdapter(table, sourceInput);
  const sink = new KafkaLakehouseSink(sourceInput, [{ adapter, mapRecord: () => ({ id: 2 }) }]);
  const checkpoints = new Map([[adapter.name, checkpoint]]);
  await assert.rejects(sink.processBatch([record(1)], { checkpoints }), (error) =>
    error instanceof SinkFanoutError && error.statuses.get(adapter.name).error.code === 'OFFSET_REGRESSION');
  assert.deepEqual(table.state.rows, [{ id: 0 }]);
});

test('Delta checks the initial table ID before adopting a refreshed handle', async () => {
  const original = new MemoryDeltaTable({ metadata: { id: 'original' } });
  const replacement = new MemoryDeltaTable({ metadata: { id: 'replacement' } });
  const sink = new DeltaSinkAdapter(original, sourceInput, { initialization: 'allow-existing' });
  original.latest = async () => replacement;
  await assert.rejects(sink.checkpoint(), { code: 'TABLE_REPLACED' });
  await assert.rejects(sink.writeBatch([], []), { code: 'TABLE_REPLACED' });
  await assert.rejects(sink.writeBatch([record()], [{}]), { code: 'TABLE_REPLACED' });
  assert.deepEqual(replacement.state.rows, []);

  const refreshed = new MemoryDeltaTable({ metadata: { id: 'original' } });
  original.latest = async () => refreshed;
  await sink.writeBatch([record()], [{ id: 1 }]);
  assert.equal((await sink.checkpoint()).nextOffsets.get(0), 1n);
  assert.deepEqual(refreshed.state.rows, [{ id: 1 }]);
  refreshed.state.metadata = undefined;
  await assert.rejects(sink.writeBatch([record(0, '1')], [{}]), { code: 'TABLE_REPLACED' });
  assert.deepEqual(refreshed.state.rows, [{ id: 1 }]);
});

test('Delta remembers an ID first exposed by a refresh or append', async () => {
  for (const phase of ['refresh', 'append']) {
    const table = new MemoryDeltaTable();
    const sink = new DeltaSinkAdapter(table, sourceInput);
    if (phase === 'refresh') {
      table.state.metadata = { id: 'first' };
      await sink.checkpoint();
    } else {
      const append = table.append.bind(table);
      table.append = async (...args) => {
        table.state.metadata = { id: 'first' };
        return append(...args);
      };
      await sink.writeBatch([record()], [{}]);
    }
    table.state.metadata = { id: 'second' };
    await assert.rejects(sink.checkpoint(), { code: 'TABLE_REPLACED' });
  }
});

test('Delta replacement during a conflict retry or append stops fanout before another partition', async () => {
  for (const phase of ['conflict', 'append']) {
    const table = new MemoryDeltaTable({ metadata: { id: 'first' } });
    const replacement = new MemoryDeltaTable({ metadata: { id: 'second' } });
    let appends = 0;
    let decisions = 0;
    table.append = async () => {
      appends++;
      if (phase === 'append') return replacement;
      table.latest = async () => replacement;
      throw Object.assign(new Error('commit conflict'), { deltaCode: 'COMMIT_CONFLICT' });
    };
    const adapter = new DeltaSinkAdapter(table, sourceInput);
    const sink = new KafkaLakehouseSink(sourceInput, [{ adapter, mapRecord: () => ({}) }], {
      onPoisonBatch() { decisions++; return 'skip'; },
    });
    await assert.rejects(sink.processBatch([record(), record(1)]), (error) => {
      assert.ok(error instanceof SinkFanoutError);
      const status = error.statuses.get('delta');
      assert.equal(status.confirmed, false);
      assert.equal(status.error.code, 'TABLE_REPLACED');
      assert.equal(resolveDestinationRetry({ shouldRetry: () => true }).shouldRetry(error), false);
      return true;
    });
    assert.equal(decisions, 0);
    assert.equal(appends, 1);
    assert.deepEqual(replacement.state.rows, []);
    if (phase === 'append') assert.equal((await adapter.checkpoint()).initialized, false);
  }
});

test('Delta rejects malformed checkpoints before mapping, writing or reporting safe offsets', async () => {
  const source = await resolveSource(sourceInput);
  const identity = source.topicIdentity;
  const suffix = `${identity}|e|1|p|0`;
  const invalid = { code: 'INVALID_CHECKPOINT' };
  for (const prefix of [deltaSourcePrefix(source), legacyDeltaSourcePrefix(source)]) {
    for (const tail of [
      ...['', ' ', '+1', '-0', '-1', '00', '1.0', '0e1', '0x1'].flatMap((token) =>
        [`${identity}|e|${token}|p|0`, `${identity}|e|1|p|${token}`]),
      '|e|1|p|0', '%ZZ|e|1|p|0', `${identity}|e|1|p`, `${suffix}|extra`,
      `${identity}|e|1|p|9007199254740992`,
    ]) {
      const id = prefix + tail;
      assert.equal(parseDeltaAppId(prefix, id), undefined, id);
      const table = new MemoryDeltaTable({ transactions: new Map([[id, 541n]]) });
      const adapter = new DeltaSinkAdapter(table, sourceInput, { initialization: 'allow-existing' });
      await assert.rejects(adapter.checkpoint(), invalid, id);
      await assert.rejects(adapter.writeBatch([record()], [{}]), invalid, id);
      assert.equal(table.state.version, 0n);
    }
    for (const version of [-1n, 5, '541']) {
      const table = new MemoryDeltaTable({ transactions: new Map([[prefix + suffix, version]]) });
      await assert.rejects(new DeltaSinkAdapter(table, sourceInput).checkpoint(), invalid);
    }
  }
  const table = new MemoryDeltaTable({ transactions: new Map([
    [deltaAppId(source, 1n, 1), 7n],
    [deltaSourcePrefix(source) + suffix.slice(0, -1), 541n],
  ]) });
  const adapter = new DeltaSinkAdapter(table, sourceInput);
  let calls = 0;
  const sink = new KafkaLakehouseSink(sourceInput, [{
    adapter, mapRecord() { calls++; return {}; },
  }], { writerEpoch: 1n, onPoisonBatch() { calls++; return 'skip'; } });
  await assert.rejects(sink.processBatch([record()]), (error) => {
    assert.ok(error instanceof SinkFanoutError);
    const status = error.statuses.get(adapter.name);
    assert.equal(status.confirmed, false);
    assert.equal(status.error.code, 'INVALID_CHECKPOINT');
    assert.equal(resolveDestinationRetry({ shouldRetry: () => true }).shouldRetry(error), false);
    return true;
  });
  assert.equal(calls, 0);
  assert.equal(table.state.version, 0n);
  table.state.transactions.delete(deltaSourcePrefix(source) + suffix.slice(0, -1));
  assert.equal((await sink.processBatch([record()])).safeOffsets.get(0), 1n);
  assert.equal(calls, 1);
});

test('corrupt Delta history discovered during a write bypasses quarantine', async () => {
  const table = new MemoryDeltaTable();
  const adapter = new DeltaSinkAdapter(table, sourceInput);
  const source = await resolveSource(sourceInput);
  let decisions = 0;
  const sink = new KafkaLakehouseSink(sourceInput, [{
    adapter,
    mapRecord() {
      table.state.transactions.set(deltaIdentityPrefix(source) + 'e|0|p|', 541n);
      return {};
    },
  }], { onPoisonBatch() { decisions++; return 'skip'; } });
  await assert.rejects(sink.processBatch([record()]), (error) => {
    assert.equal(error.statuses.get(adapter.name).error.code, 'INVALID_CHECKPOINT');
    return true;
  });
  assert.equal(decisions, 0);
  assert.equal(table.state.version, 0n);
});

test('Delta preserves escaped identities and large offsets across current and legacy markers', async () => {
  const source = await resolveSource({ ...sourceInput, topicIdentity: 'München | % /' });
  const epoch = 9007199254740993n;
  const id = deltaAppId(source, epoch, 0);
  const legacy = legacyDeltaSourcePrefix(source) + id.slice(deltaSourcePrefix(source).length);
  const table = new MemoryDeltaTable({ transactions: new Map([
    [id, 2n], [legacy, epoch], ['kafka-lakehouse-ts-v1|other|id|e|0|p|', -1n],
  ]) });
  const result = await new DeltaSinkAdapter(table, source).checkpoint();
  assert.equal(result.writerEpoch, epoch);
  assert.deepEqual([...result.nextOffsets], [[0, epoch]]);
});

test('Iceberg sink stops when its table is replaced under the same name', async () => {
  const catalog = new MemoryIcebergCatalog({
    'table-uuid': 'first', 'current-snapshot-id': -1n, snapshots: [], properties: {},
  });
  const sink = new IcebergSinkAdapter(catalog, tableIdentifier, sourceInput);
  assert.equal((await sink.writeBatch([record(0, '0')], [{ id: 0 }])).insertedRows, 1);
  assert.equal((await sink.checkpoint()).nextOffsets.get(0), 1n);
  // Someone drops the table and creates it again.
  catalog.metadata = { 'table-uuid': 'second', 'current-snapshot-id': -1n, snapshots: [], properties: {} };
  await assert.rejects(sink.checkpoint(), (error) => error.code === 'TABLE_REPLACED');
  await assert.rejects(sink.writeBatch([record(0, '1')], [{ id: 1 }]),
    (error) => error.code === 'TABLE_REPLACED' && /stream\.orders/u.test(error.message));
  assert.equal(catalog.appendCalls.length, 1);
  // A restarted sink starts a new stream into the new table.
  const restarted = new IcebergSinkAdapter(catalog, tableIdentifier, sourceInput);
  assert.equal((await restarted.writeBatch([record(0, '0')], [{ id: 0 }])).insertedRows, 1);
});

test('an unavailable Iceberg checkpoint cannot turn an uncertain commit into a skip or retry', async () => {
  const catalog = new MemoryIcebergCatalog();
  const failure = new Error('response lost', { cause: { icebergCode: 'COMMIT_STATE_UNKNOWN' } });
  catalog.beforeTransactionFailures.push(failure);
  const load = catalog.loadTableMetadata.bind(catalog);
  let reads = 0;
  catalog.loadTableMetadata = async () => {
    if (++reads === 2) throw Object.assign(new Error('catalog unavailable'), { status: 503 });
    return load();
  };
  const adapter = new IcebergSinkAdapter(catalog, tableIdentifier, sourceInput);
  let decisions = 0;
  const sink = new KafkaLakehouseSink(sourceInput, [{ adapter, mapRecord: () => ({ id: 1 }) }], {
    onPoisonBatch() { decisions++; return 'skip'; },
  });
  const retry = resolveDestinationRetry({ shouldRetry: () => true });
  await assert.rejects(sink.processBatch([record()]), (error) => {
    assert.ok(error instanceof SinkFanoutError);
    assert.equal(error.statuses.get(adapter.name).error, failure);
    assert.equal(retry.shouldRetry(error), false);
    return true;
  });
  assert.equal(decisions, 0);
  assert.deepEqual(catalog.appendCalls, []);
  assert.equal((await adapter.checkpoint()).nextOffsets.size, 0);
});

test('Iceberg sink handles initialization, conflict retries, unknown commits, and branches', async () => {
  assert.throws(() => new IcebergSinkAdapter(new MemoryIcebergCatalog(), tableIdentifier, sourceInput, { name: ' ' }),
    (error) => error.code === 'INVALID_ARGUMENT');
  assert.throws(() => new IcebergSinkAdapter(new MemoryIcebergCatalog(), tableIdentifier, sourceInput, { conflictRetries: -1 }),
    (error) => error.code === 'INVALID_ARGUMENT');
  assert.throws(() => new IcebergSinkAdapter(new MemoryIcebergCatalog(), tableIdentifier, sourceInput, { conflictRetries: 1.5 }),
    (error) => error.code === 'INVALID_ARGUMENT');
  const oldMetadata = {
    'current-snapshot-id': 9n,
    snapshots: [{ 'snapshot-id': 9n }],
    properties: {},
  };
  const stringEmptyHead = new IcebergSinkAdapter(new MemoryIcebergCatalog({
    'current-snapshot-id': '-1', snapshots: [], properties: {},
  }), tableIdentifier, sourceInput);
  assert.equal((await stringEmptyHead.checkpoint()).initialized, false);
  const nullHead = new IcebergSinkAdapter(new MemoryIcebergCatalog({
    'current-snapshot-id': null, snapshots: [], properties: {},
  }), tableIdentifier, sourceInput);
  assert.equal((await nullHead.checkpoint()).initialized, false);
  await assert.rejects(new IcebergSinkAdapter(new MemoryIcebergCatalog(oldMetadata), tableIdentifier, sourceInput).checkpoint(),
    (error) => error.code === 'UNINITIALIZED_TABLE');
  await assert.rejects(new IcebergSinkAdapter(new MemoryIcebergCatalog(oldMetadata), tableIdentifier, sourceInput)
    .writeBatch([record()], [{}]), (error) => error.code === 'UNINITIALIZED_TABLE');
  const allowed = new IcebergSinkAdapter(new MemoryIcebergCatalog(oldMetadata), tableIdentifier, sourceInput,
    { initialization: 'allow-existing' });
  assert.equal((await allowed.checkpoint()).initialized, false);

  const currentReadFailure = new MemoryIcebergCatalog({
    get snapshots() { throw new Error('bad current metadata'); },
    'current-snapshot-id': -1n,
    properties: {},
  });
  await assert.rejects(new IcebergSinkAdapter(currentReadFailure, tableIdentifier, sourceInput).checkpoint(), /bad current metadata/u);
  let snapshotReads = 0;
  const legacyReadFailure = new MemoryIcebergCatalog({
    get snapshots() {
      snapshotReads += 1;
      if (snapshotReads > 1) throw new Error('bad legacy metadata');
      return [];
    },
    'current-snapshot-id': -1n,
    properties: {},
  });
  await assert.rejects(new IcebergSinkAdapter(legacyReadFailure, tableIdentifier, sourceInput).checkpoint(), /bad legacy metadata/u);

  const resolvedSource = await resolveSource(sourceInput);
  const currentKey = icebergCheckpointKey(resolvedSource);
  const legacyKey = legacyIcebergCheckpointKey(resolvedSource);
  const legacyMetadata = {
    'current-snapshot-id': 1n,
    snapshots: [{ 'snapshot-id': 1n, summary: { [legacyKey]: persisted({ nextOffsets: { 0: '5' } }) } }],
    properties: {},
  };
  assert.equal((await new IcebergSinkAdapter(new MemoryIcebergCatalog(legacyMetadata), tableIdentifier, sourceInput)
    .checkpoint()).nextOffsets.get(0), 5n);
  const expiredMetadata = {
    'current-snapshot-id': 2n,
    snapshots: [{ 'snapshot-id': 2n, 'parent-snapshot-id': 1n }],
    properties: {},
  };
  await assert.rejects(new IcebergSinkAdapter(new MemoryIcebergCatalog(expiredMetadata), tableIdentifier, sourceInput).checkpoint(),
    (error) => error.code === 'CHECKPOINT_EXPIRED');
  assert.equal((await new IcebergSinkAdapter(new MemoryIcebergCatalog(expiredMetadata), tableIdentifier, sourceInput,
    { initialization: 'allow-existing' }).checkpoint()).initialized, false);

  const oldIdentityMetadata = {
    'current-snapshot-id': 1n,
    snapshots: [{
      'snapshot-id': 1n,
      summary: { [currentKey]: persisted({ topicIdentity: 'old-incarnation', nextOffsets: { 0: '5' }, writerEpoch: '2' }) },
    }],
    properties: {},
  };
  const resetSink = new IcebergSinkAdapter(new MemoryIcebergCatalog(oldIdentityMetadata), tableIdentifier, sourceInput,
    { acceptTopicReset: () => true });
  const resetCheckpoint = await resetSink.checkpoint();
  assert.equal(resetCheckpoint.topicIdentity, 'incarnation-1');
  assert.equal(resetCheckpoint.nextOffsets.size, 0);
  const resetWrite = await resetSink.writeBatch([record(0, '0')], [{ id: 0 }], 2n);
  assert.equal(resetWrite.insertedRows, 1);
  assert.equal(resetWrite.checkpoint.nextOffsets.get(0), 1n);

  const fencedMetadata = {
    'current-snapshot-id': 1n,
    snapshots: [{
      'snapshot-id': 1n,
      summary: { [currentKey]: persisted({ nextOffsets: { 0: '0' }, writerEpoch: '5' }) },
    }],
    properties: {},
  };
  await assert.rejects(new IcebergSinkAdapter(new MemoryIcebergCatalog(fencedMetadata), tableIdentifier, sourceInput)
    .writeBatch([record(0, '0')], [{}], 4n), (error) => error.code === 'WRITER_FENCED');

  const catalog = new MemoryIcebergCatalog();
  const conflict = Object.assign(new Error('conflict'), { code: 'COMMIT_CONFLICT' });
  catalog.beforeTransactionFailures.push(conflict);
  const sink = new IcebergSinkAdapter(catalog, tableIdentifier, sourceInput, { conflictRetries: 1, branch: 'dev' });
  const committed = await sink.writeBatch([record(0, '0'), record(1, '4')], [{ id: 0 }, { id: 4 }], 2n);
  assert.equal(committed.insertedRows, 2);
  assert.equal(committed.checkpoint.nextOffsets.get(1), 5n);
  assert.equal(catalog.appendCalls.length, 1);
  assert.equal(catalog.appendCalls[0].options.branch, 'dev');
  assert.equal(catalog.metadata.properties[icebergTableCheckpointKey(await sink.resolvedSource(), 'dev')] !== undefined, true);
  assert.equal((await sink.writeBatch([record()], [{}], 2n)).insertedRows, 0);
  assert.equal((await sink.writeBatch([], [], 2n)).checkpoint.initialized, true);

  const exhaustedConflict = Object.assign(new Error('conflict retries exhausted'), { code: 'COMMIT_CONFLICT' });
  const exhaustedCatalog = new MemoryIcebergCatalog();
  exhaustedCatalog.beforeTransactionFailures.push(exhaustedConflict);
  const exhaustedSink = new IcebergSinkAdapter(exhaustedCatalog, tableIdentifier, sourceInput, { conflictRetries: 0 });
  await assert.rejects(exhaustedSink.writeBatch([record()], [{}]), (error) => error === exhaustedConflict);

  const uncertainCatalog = new MemoryIcebergCatalog();
  uncertainCatalog.afterTransactionFailures.push(Object.assign(
    new Error('unknown', { cause: { icebergCode: 'COMMIT_STATE_UNKNOWN' } }),
    { status: 409 },
  ));
  const uncertainSink = new IcebergSinkAdapter(uncertainCatalog, tableIdentifier, sourceInput);
  const recovered = await uncertainSink.writeBatch([record()], [{ id: 1 }]);
  assert.equal(recovered.insertedRows, 0);
  assert.equal(recovered.checkpoint.nextOffsets.get(0), 1n);
  assert.equal(uncertainCatalog.appendCalls.length, 1);

  const failedUnknownCatalog = new MemoryIcebergCatalog();
  failedUnknownCatalog.beforeTransactionFailures.push(Object.assign(new Error('unknown'), { code: 'COMMIT_STATE_UNKNOWN' }));
  const failedUnknownSink = new IcebergSinkAdapter(failedUnknownCatalog, tableIdentifier, sourceInput);
  await assert.rejects(failedUnknownSink.writeBatch([record()], [{}]), /unknown/u);

  const stringFailureCatalog = new MemoryIcebergCatalog();
  stringFailureCatalog.beforeTransactionFailures.push('plain failure');
  const stringFailureSink = new IcebergSinkAdapter(stringFailureCatalog, tableIdentifier, sourceInput);
  await assert.rejects(stringFailureSink.writeBatch([record()], [{}]), (error) => error === 'plain failure');

  const skippedCatalog = new MemoryIcebergCatalog();
  const skippedSink = new IcebergSinkAdapter(skippedCatalog, tableIdentifier, sourceInput);
  const skippedResult = await skippedSink.writeBatch([record()], [SKIPPED_ROW]);
  assert.equal(skippedResult.insertedRows, 0);
  assert.deepEqual(skippedCatalog.appendCalls[0].rows, []);
  assert.equal(skippedCatalog.appendCalls[0].options.commitEmpty, true);
  const restarted = new IcebergSinkAdapter(skippedCatalog, tableIdentifier, sourceInput);
  assert.equal((await restarted.checkpoint()).nextOffsets.get(0), 1n);

  const legacy = new MemoryIcebergCatalog();
  const transaction = legacy.transaction.bind(legacy);
  legacy.transaction = (id, work) =>
    transaction(id, (draft) => work({ ...draft, append: async () => {} }));
  const legacySink = new IcebergSinkAdapter(legacy, tableIdentifier, sourceInput);
  await assert.rejects(legacySink.writeBatch([record()], [SKIPPED_ROW]),
    { code: 'SINK_COMMIT_FAILED' });
});

test('batch buffer flushes durable records and ignores stale entries', async () => {
  const committed = [];
  const checkpointValue = checkpoint('sink', new Map([[0, 1n]]));
  const checkpoints = new Map();
  let calls = 0;
  const buffer = createBatchBuffer({
    sink: { async processBatch() { calls += 1; return bufferResult(0n, new Map([['sink', { checkpoint: checkpointValue }]])); } },
    source: () => ({ topic: 'orders' }),
    maxWaitMs: 0,
    maxRecords: 10,
    destinationRetry: noDestinationRetry,
    checkpoints,
    commitOffsets: async (offsets) => { committed.push(offsets); },
    onProgress: async () => {},
  });
  await buffer.enqueue({ payload: batchPayload(), records: [record()] });
  assert.equal(calls, 1);
  assert.equal(checkpoints.get('sink'), checkpointValue);
  assert.deepEqual(committed, [[{ topic: 'orders', partition: 0, offset: '1' }]]);
  await buffer.enqueue({ payload: batchPayload({ stale: true }), records: [record()] });
  await buffer.enqueue({ payload: batchPayload({ running: false }), records: [record()] });
  assert.equal(calls, 1);
  await buffer.flush();
  buffer.close(new Error('closed'));
  await assert.rejects(buffer.enqueue({ payload: batchPayload(), records: [] }), /closed/u);
});

test('batch buffer reports missing durability, sink failures, and heartbeat errors', async () => {
  const payload = batchPayload();
  const insufficient = createBatchBuffer({
    sink: { async processBatch() { return { statuses: new Map(), safeOffsets: new Map() }; } },
    source: () => ({ topic: 'orders' }), maxWaitMs: 0, maxRecords: 1,
    destinationRetry: noDestinationRetry,
    checkpoints: new Map(), commitOffsets: async () => {},
  });
  await assert.rejects(insufficient.enqueue({ payload, records: [record()] }),
    (error) => error.code === 'INVALID_CHECKPOINT');

  const failedCheckpoint = checkpoint('sink', new Map([[0, 1n]]));
  const fanout = new SinkFanoutError(new Map([['sink', { checkpoint: failedCheckpoint }]]));
  const failing = createBatchBuffer({
    sink: { async processBatch() { throw fanout; } },
    source: () => ({ topic: 'orders' }), maxWaitMs: 0, maxRecords: 1,
    destinationRetry: noDestinationRetry,
    checkpoints: new Map(), commitOffsets: async () => {},
  });
  await assert.rejects(failing.enqueue({ payload: batchPayload(), records: [record()] }),
    (error) => error === fanout);

  const originalSetInterval = globalThis.setInterval;
  const originalClearInterval = globalThis.clearInterval;
  let tick;
  globalThis.setInterval = (callback) => { tick = callback; return 1; };
  globalThis.clearInterval = () => {};
  try {
    const heartbeatError = new Error('heartbeat failed');
    const heartbeated = createBatchBuffer({
      sink: { async processBatch() { tick(); return bufferResult(0n); } },
      source: () => ({ topic: 'orders' }), maxWaitMs: 0, maxRecords: 1,
      destinationRetry: noDestinationRetry,
      checkpoints: new Map(), commitOffsets: async () => {},
    });
    await assert.rejects(heartbeated.enqueue({
      payload: batchPayload({ heartbeat: async () => { throw heartbeatError; } }),
      records: [record()],
    }), (error) => error === heartbeatError);

    let resolveHeartbeat;
    let heartbeatCalls = 0;
    const heartbeatPending = new Promise((resolve) => { resolveHeartbeat = resolve; });
    const healthyHeartbeat = createBatchBuffer({
      sink: { async processBatch() { tick(); tick(); resolveHeartbeat(); return bufferResult(0n); } },
      source: () => ({ topic: 'orders' }), maxWaitMs: 0, maxRecords: 1,
      destinationRetry: noDestinationRetry,
      checkpoints: new Map(), commitOffsets: async () => {},
    });
    await healthyHeartbeat.enqueue({
      payload: batchPayload({ heartbeat: async () => { heartbeatCalls += 1; return heartbeatPending; } }),
      records: [record()],
    });
    assert.equal(heartbeatCalls, 2);
  } finally {
    globalThis.setInterval = originalSetInterval;
    globalThis.clearInterval = originalClearInterval;
  }
});

test('batch buffer serializes overlapping flushes and rejects queued work on close', async () => {
  let release;
  const first = new Promise((resolve) => { release = resolve; });
  let calls = 0;
  const buffer = createBatchBuffer({
    sink: {
      async processBatch(records) {
        calls += 1;
        if (calls === 1) await first;
        return bufferResult(BigInt(records.at(-1).offset));
      },
    },
    source: () => ({ topic: 'orders' }), maxWaitMs: 100, maxRecords: 4,
    destinationRetry: noDestinationRetry,
    checkpoints: new Map(), commitOffsets: async () => {},
  });
  const firstEntry = buffer.enqueue({ payload: batchPayload(), records: [record()] });
  const flushing = buffer.flush();
  const secondEntry = buffer.enqueue({ payload: batchPayload({ offset: '1' }), records: [record(0, '1')] });
  release();
  await Promise.all([firstEntry, flushing, secondEntry]);
  assert.equal(calls, 2);

  const pending = createBatchBuffer({
    sink: { async processBatch() { return bufferResult(); } },
    source: () => ({ topic: 'orders' }), maxWaitMs: 1000, maxRecords: 10,
    destinationRetry: noDestinationRetry,
    checkpoints: new Map(), commitOffsets: async () => {},
  });
  const queued = pending.enqueue({ payload: batchPayload(), records: [record()] });
  pending.close(new Error('queue closed'));
  await assert.rejects(queued, /queue closed/u);
});

test('batch buffer commits the highest safe offset for duplicate partition entries', async () => {
  const commits = [];
  const buffer = createBatchBuffer({
    sink: { async processBatch() { return { statuses: new Map(), safeOffsets: new Map([[0, 2n]]) }; } },
    source: () => ({ topic: 'orders' }),
    maxWaitMs: 1000,
    maxRecords: 2,
    destinationRetry: noDestinationRetry,
    checkpoints: new Map(),
    commitOffsets: async (offsets) => { commits.push(offsets); },
  });
  await Promise.all([
    buffer.enqueue({ payload: batchPayload('0'), records: [record(0, '0')] }),
    buffer.enqueue({ payload: batchPayload('1'), records: [record(0, '1')] }),
  ]);
  assert.deepEqual(commits, [[{ topic: 'orders', partition: 0, offset: '2' }]]);
  buffer.close(new Error('closed'));
});

test('batch buffer retries temporary destination failures with bounded backoff', async () => {
  const retryError = Object.assign(new Error('destination temporarily unavailable'), { status: 503 });
  const retries = [];
  let calls = 0;
  const buffer = createBatchBuffer({
    sink: {
      async processBatch() {
        calls += 1;
        if (calls === 1) throw retryError;
        return bufferResult(0n);
      },
    },
    source: () => ({ topic: 'orders' }),
    maxWaitMs: 0,
    maxRecords: 1,
    destinationRetry: resolveDestinationRetry({
      initialBackoffMs: 1,
      maxBackoffMs: 1,
      maxRetries: 1,
    }),
    onRetry: (event) => { retries.push(event); },
    checkpoints: new Map(),
    commitOffsets: async () => {},
  });

  await buffer.enqueue({ payload: batchPayload(), records: [record()] });
  assert.equal(calls, 2);
  assert.deepEqual(retries.map(({ error, retry, delayMs }) => ({ error, retry, delayMs })), [
    { error: retryError, retry: 1, delayMs: 1 },
  ]);
  buffer.close(new Error('closed'));
});

for (const change of ['progress', 'heartbeat']) {
  test(`batch buffer keeps only current partitions after a ${change} callback`, async () => {
    const resolved = [];
    const heartbeats = [];
    const commits = [];
    let revoked = false;
    const buffer = createBatchBuffer({
      sink: {
        async processBatch() {
          return { statuses: new Map(), safeOffsets: new Map([[0, 1n], [1, 1n]]) };
        },
      },
      source: () => sourceInput,
      maxWaitMs: 1000,
      maxRecords: 2,
      destinationRetry: noDestinationRetry,
      onProgress: () => { if (change === 'progress') revoked = true; },
      checkpoints: new Map(),
      commitOffsets: async (offsets) => { commits.push(offsets); },
    });
    await Promise.all([0, 1].map((partition) => buffer.enqueue({
      records: [record(partition)],
      payload: {
        ...batchPayload(),
        batch: { topic: 'orders', partition, messages: [{ offset: '0' }] },
        isStale: () => partition === 0 && revoked,
        resolveThrough() { resolved.push(partition); },
        async heartbeat() {
          heartbeats.push(partition);
          if (change === 'heartbeat' && partition === 0) {
            revoked = true;
            throw new Error('partition revoked');
          }
        },
      },
    })));
    assert.deepEqual(heartbeats, change === 'heartbeat' ? [0, 1] : [1]);
    assert.deepEqual(resolved, [1]);
    assert.deepEqual(commits, [[{ topic: 'orders', partition: 1, offset: '1' }]]);
  });
}

test('a stopped consumer leaves the entire retry for the next owner', async () => {
  let running = true;
  let attempts = 0;
  const buffer = createBatchBuffer({
    sink: { async processBatch() { attempts++; throw Object.assign(new Error('retry'), { status: 503 }); } },
    source: () => sourceInput,
    maxWaitMs: 0,
    maxRecords: 1,
    checkpoints: new Map(),
    destinationRetry: resolveDestinationRetry({ maxRetries: 1, initialBackoffMs: 1 }),
    onRetry: () => { running = false; },
    commitOffsets: async () => assert.fail('unexpected offset commit'),
  });
  await buffer.enqueue({ payload: { ...batchPayload(), isRunning: () => running }, records: [record()] });
  assert.equal(attempts, 1);
});

for (const phase of ['retry', 'write', 'fanout', 'heartbeat']) {
  test(`KafkaJS drops the old assignment when a rebalance interrupts a ${phase}`, async () => {
    const consumer = new RunnerConsumer({ events: { GROUP_JOIN: 'join', REBALANCING: 'rebalance' } });
    consumer.stop = undefined;
    const join = (partitions) => consumer.emit('join', { payload: { memberAssignment: { orders: partitions } } });
    const rejoin = async () => {
      await consumer.emit('rebalance');
      await join(phase === 'retry' ? [1] : [0]);
    };
    const writes = [];
    const resolved = [];
    const sink = runnerSink();
    const process = sink.processBatch;
    sink.processBatch = async (records, context) => {
      writes.push(records[0].value);
      const result = await process(records);
      if (writes.length === 1) {
        if (phase === 'retry') throw Object.assign(new Error('retry'), { status: 503 });
        if (phase === 'write' || phase === 'fanout') await rejoin();
        if (phase === 'fanout') {
          throw new SinkFanoutError(new Map([
            ...result.statuses,
            ['lagging', { confirmed: false, error: { status: 503 } }],
          ]));
        }
      } else {
        assert.equal(context.checkpoints.get('sink').nextOffsets.size, 0);
      }
      return result;
    };
    consumer.runImpl = async ({ eachBatch }) => {
      await join([0]);
      let heartbeats = 0;
      await eachBatch({
        ...eachBatchPayload({ message: { value: 'old' } }),
        resolveOffset() { resolved.push('old'); },
        async heartbeat() { if (++heartbeats === 2 && phase === 'heartbeat') await rejoin(); },
      });
      await eachBatch({
        ...eachBatchPayload({ partition: phase === 'retry' ? 1 : 0, message: { value: 'new' } }),
        resolveOffset() { resolved.push('new'); },
      });
    };
    await runKafkaJsSink(consumer, sink, {
      maxBatchWaitMs: 0,
      destinationRetry: { maxRetries: 1, initialBackoffMs: 1 },
      onRetry: rejoin,
    });
    assert.deepEqual(writes, ['old', 'new']);
    assert.deepEqual(resolved, ['new']);
    assert.deepEqual(consumer.commits, [[{ topic: 'orders', partition: phase === 'retry' ? 1 : 0, offset: '1' }]]);
  });
}

test('KafkaJS runner validates startup options and maps Kafka offset bounds', async () => {
  const consumer = new RunnerConsumer();
  consumer.stop = undefined;
  const sink = runnerSink();
  const invalidOptions = [
    { maxBatchWaitMs: -1 },
    { maxBufferedRecords: 0 },
    { offsetBoundsCheckIntervalMs: 0 },
    { sourceIdentityCheckIntervalMs: -1 },
    { partitionsConsumedConcurrently: 0 },
    { initialOffset: 'by_duration:PT' },
    { initialOffset: 'by_duration:PT15M' },
    { initialOffset: 'by_duration:PT15M', fetchOffsetsAtTimestamp: null },
    { initialOffsets: new Map([[-1, 0n]]) },
    { initialOffsets: new Map([[0, -1n]]) },
  ];
  for (const options of invalidOptions) {
    await assert.rejects(runKafkaJsSink(consumer, sink, options), (error) => error.code === 'INVALID_ARGUMENT');
  }
  const alreadyAborted = new AbortController();
  alreadyAborted.abort();
  await runKafkaJsSink(consumer, sink, { signal: alreadyAborted.signal });
  assert.equal(consumer.connectCalls, 0);
  const abortDuringResolve = new AbortController();
  const lateSink = runnerSink({
    async resolveSource() {
      abortDuringResolve.abort();
      return { topic: 'orders', groupId: 'g', topicIdentity: 'i', sourceId: 'orders' };
    },
  });
  await runKafkaJsSink(consumer, lateSink, { signal: abortDuringResolve.signal });
  assert.equal(consumer.connectCalls, 0);

  let subscribeOptions;
  const fromBeginning = new RunnerConsumer();
  fromBeginning.stop = undefined;
  fromBeginning.subscribe = async (options) => { subscribeOptions = options; };
  await runKafkaJsSink(fromBeginning, runnerSink(), { fromBeginning: false });
  assert.equal(subscribeOptions.fromBeginning, false);

  const bounds = await kafkaJsOffsetBounds({
    async fetchTopicOffsets(topic) {
      assert.equal(topic, 'orders');
      return [
        { partition: 0, offset: '8' },
        { partition: 1, offset: '9', low: '2', high: '7' },
      ];
    },
  })('orders');
  assert.deepEqual(bounds, [
    { partition: 0, low: 0n, high: 8n },
    { partition: 1, low: 2n, high: 7n },
  ]);

  const timestampLookups = [];
  const timestampOffsets = kafkaJsOffsetsAtTimestamp({
    async fetchTopicOffsetsByTimestamp(topic, timestamp) {
      timestampLookups.push({ topic, timestamp });
      return [{ partition: 0, offset: '-1' }];
    },
  });
  assert.deepEqual(await timestampOffsets('orders', 123n), [{ partition: 0, offset: -1n }]);
  assert.deepEqual(timestampLookups, [{ topic: 'orders', timestamp: 123 }]);
  await assert.rejects(timestampOffsets('orders', -1n), { code: 'INVALID_ARGUMENT' });
  await assert.rejects(kafkaJsOffsetsAtTimestamp({
    async fetchTopicOffsetsByTimestamp() { return [{ partition: 0, offset: '-2' }]; },
  })('orders', 123n), { code: 'INVALID_ARGUMENT' });
});

test('KafkaJS runner indexes sparse offset bounds once per refresh and reuses them for batches', async () => {
  const consumer = new RunnerConsumer({ events: { GROUP_JOIN: 'join' } });
  consumer.stop = undefined;
  const partitions = Array.from({ length: 64 }, (_, i) => i * 7);
  let reads = 0;
  let fetches = 0;
  const bounds = partitions.map((partition) => ({
    get partition() {
      reads += 1;
      return partition;
    },
    low: 0n,
    high: BigInt(10 + partition),
  })).reverse();
  consumer.runImpl = async ({ eachBatch }) => {
    await consumer.emit('join', { payload: { memberAssignment: { orders: partitions } } });
    const assignmentReads = reads;
    assert.ok(assignmentReads <= 2 * partitions.length, `Read ${assignmentReads} partition keys`);
    await eachBatch(eachBatchPayload({ offset: '10', fetchedOffset: '10' }));
    assert.equal(reads, assignmentReads);
  };
  await runKafkaJsSink(consumer, runnerSink(), {
    maxBatchWaitMs: 0,
    initialOffset: 'by_duration:PT15M',
    fetchOffsetsAtTimestamp: async () => partitions.map((partition) => ({ partition, offset: -1n })),
    fetchOffsetBounds: () => {
      fetches += 1;
      return bounds;
    },
  });
  assert.equal(fetches, 1);
  assert.deepEqual(consumer.seeks, partitions.map((partition) => ({
    topic: 'orders', partition, offset: String(10 + partition),
  })));
});

test('duplicate broker bounds cannot silently replace the first partition watermark', () => {
  assert.throws(() => indexBounds([
    { partition: 1, low: 0n, high: 10n },
    { partition: 1, low: 0n, high: 20n },
  ]), { code: 'INVALID_ARGUMENT' });
});

test('KafkaJS runner seeks new partitions to timestamp lookbacks and falls back to the end', async () => {
  const consumer = new RunnerConsumer({ events: { GROUP_JOIN: 'join' } });
  consumer.stop = undefined;
  consumer.runImpl = async ({ eachBatch }) => {
    await consumer.emit('join', { payload: { memberAssignment: { orders: [0] } } });
    await eachBatch(eachBatchPayload({ offset: '5', fetchedOffset: '5' }));
  };
  let timestamp;
  const startedAt = Date.now();
  await runKafkaJsSink(consumer, runnerSink(), {
    maxBatchWaitMs: 0,
    initialOffset: 'by_duration:PT15M',
    fetchOffsetsAtTimestamp: async (topic, value) => {
      assert.equal(topic, 'orders');
      timestamp = value;
      return [{ partition: 0, offset: 5n }];
    },
    fetchOffsetBounds: async () => [{ partition: 0, low: 0n, high: 10n }],
  });
  assert.deepEqual(consumer.seeks, [{ topic: 'orders', partition: 0, offset: '5' }]);
  assert.ok(timestamp >= BigInt(startedAt - 15 * 60_000));
  assert.ok(timestamp <= BigInt(Date.now() - 15 * 60_000));

  const noMatch = new RunnerConsumer({ events: { GROUP_JOIN: 'join' } });
  noMatch.stop = undefined;
  noMatch.runImpl = async ({ eachBatch }) => {
    await noMatch.emit('join', { payload: { memberAssignment: { orders: [0] } } });
    await eachBatch(eachBatchPayload({ offset: '10', fetchedOffset: '10' }));
  };
  await runKafkaJsSink(noMatch, runnerSink(), {
    maxBatchWaitMs: 0,
    initialOffset: 'by_duration:PT15M',
    fetchOffsetsAtTimestamp: async () => [{ partition: 0, offset: -1n }],
    fetchOffsetBounds: async () => [{ partition: 0, low: 0n, high: 10n }],
  });
  assert.deepEqual(noMatch.seeks, [{ topic: 'orders', partition: 0, offset: '10' }]);

  const invalidLookup = new RunnerConsumer({ events: { GROUP_JOIN: 'join' } });
  invalidLookup.stop = undefined;
  invalidLookup.runImpl = async ({ eachBatch }) => {
    await invalidLookup.emit('join', { payload: { memberAssignment: { orders: [0] } } });
    await eachBatch(eachBatchPayload({ offset: '0', fetchedOffset: '0' }));
  };
  await assert.rejects(runKafkaJsSink(invalidLookup, runnerSink(), {
    initialOffset: 'by_duration:PT15M',
    fetchOffsetsAtTimestamp: async () => [{ partition: 0, offset: -2n }],
  }), { code: 'INVALID_ARGUMENT' });
});

test('timestamp starts are cached across rebalances but refreshed for a recreated topic', async () => {
  const consumer = new RunnerConsumer({ events: { GROUP_JOIN: 'join' } });
  consumer.stop = undefined;
  const sink = runnerSink();
  const initial = await sink.resolveSource();
  const join = () => consumer.emit('join', { payload: { memberAssignment: { orders: [0] } } });
  consumer.runImpl = async () => {
    await join();
    await join();
    sink.setSource({ ...initial, topicIdentity: 'incarnation-2' });
    await join();
  };
  const lookups = [];
  await runKafkaJsSink(consumer, sink, {
    initialOffset: 'by_duration:PT15M',
    fetchOffsetsAtTimestamp: async (_topic, timestamp) => {
      lookups.push(timestamp);
      return [{ partition: 0, offset: lookups.length === 1 ? 4n : 1n }];
    },
  });
  assert.deepEqual(consumer.seeks.map(({ offset }) => offset), ['4', '4', '1']);
  assert.equal(lookups.length, 2);
  assert.equal(lookups[0], lookups[1]);
});

test('late lookups from the previous topic cannot change the new start offset', async () => {
  for (const delayed of ['timestamp', 'bounds']) {
    const consumer = new RunnerConsumer({ events: { GROUP_JOIN: 'join' } });
    consumer.stop = undefined;
    const sink = runnerSink();
    const initial = await sink.resolveSource();
    const started = Promise.withResolvers();
    const pending = Promise.withResolvers();
    let oldTopic = true;
    consumer.runImpl = async ({ eachBatch }) => {
      const first = eachBatch(eachBatchPayload());
      await started.promise;
      oldTopic = false;
      sink.setSource({ ...initial, topicIdentity: 'incarnation-2' });
      await eachBatch(eachBatchPayload());
      pending.resolve(delayed === 'timestamp'
        ? [{ partition: 0, offset: 8n }]
        : [{ partition: 0, low: 5n, high: 8n }]);
      await first;
      await consumer.emit('join', { payload: { memberAssignment: { orders: [0] } } });
    };
    await runKafkaJsSink(consumer, sink, {
      initialOffset: 'by_duration:PT15M',
      fetchOffsetsAtTimestamp: async () => {
        if (oldTopic && delayed === 'timestamp') {
          started.resolve();
          return pending.promise;
        }
        return [{ partition: 0, offset: -1n }];
      },
      fetchOffsetBounds: async () => {
        if (oldTopic) {
          started.resolve();
          return pending.promise;
        }
        return [{ partition: 0, low: 0n, high: 2n }];
      },
    });
    assert.deepEqual(consumer.seeks.map(({ offset }) => offset), ['2', '2']);
    assert.deepEqual(consumer.commits, []);
  }
});

test('KafkaJS runner uses one timestamp cutoff across later partition assignments', async () => {
  const originalNow = Date.now;
  let now = originalNow();
  Date.now = () => now;
  try {
    const consumer = new RunnerConsumer({ events: { GROUP_JOIN: 'join' } });
    consumer.stop = undefined;
    const lookups = [];
    consumer.runImpl = async ({ eachBatch }) => {
      await consumer.emit('join', { payload: { memberAssignment: { orders: [0] } } });
      now += 60_000;
      await consumer.emit('join', { payload: { memberAssignment: { orders: [1] } } });
      await eachBatch(eachBatchPayload({ partition: 1, offset: '5', fetchedOffset: '5' }));
    };

    await runKafkaJsSink(consumer, runnerSink(), {
      maxBatchWaitMs: 0,
      initialOffset: 'by_duration:PT15M',
      fetchOffsetsAtTimestamp: async (topic, timestamp) => {
        lookups.push({ topic, timestamp });
        return [{ partition: lookups.length === 1 ? 0 : 1, offset: 5n }];
      },
    });

    assert.equal(lookups.length, 2);
    assert.equal(lookups[0].topic, 'orders');
    assert.equal(lookups[1].topic, 'orders');
    assert.equal(lookups[0].timestamp, lookups[1].timestamp);
    assert.deepEqual(consumer.seeks.map(({ partition, offset }) => [partition, offset]), [
      [0, '5'],
      [1, '5'],
    ]);
  } finally {
    Date.now = originalNow;
  }
});

test('KafkaJS runner processes records without listener events and reports callback failures', async () => {
  const consumer = new RunnerConsumer();
  consumer.stop = undefined;
  let committed;
  consumer.commitOffsets = async (offsets) => { committed = offsets; };
  let processed;
  const sink = runnerSink({
    async processBatch(records) {
      processed = records;
      const cp = checkpoint('sink', new Map([[0, 1n]]));
      return {
        source: { topic: 'orders' },
        statuses: new Map([['sink', { checkpoint: cp }]]),
        targetOffsets: new Map([[0, 1n]]),
        safeOffsets: new Map([[0, 1n]]),
      };
    },
  });
  consumer.runImpl = async ({ eachBatch }) => {
    await eachBatch(eachBatchPayload({ message: {
      key: Buffer.from('k'), timestamp: '12', headers: { trace: 'abc' },
    } }));
    await eachBatch(eachBatchPayload({ offset: '1', message: {} , stale: true }));
    await eachBatch({ ...eachBatchPayload(), batch: { topic: 'orders', partition: 0, messages: [] } });
  };
  await runKafkaJsSink(consumer, sink, { maxBatchWaitMs: 0 });
  assert.equal(processed.length, 1);
  assert.equal(processed[0].key.toString(), 'k');
  assert.equal(processed[0].timestamp, '12');
  assert.deepEqual(processed[0].headers, { trace: 'abc' });
  assert.deepEqual(committed, [{ topic: 'orders', partition: 0, offset: '1' }]);

  const wrongTopic = new RunnerConsumer();
  wrongTopic.stop = undefined;
  wrongTopic.runImpl = async ({ eachBatch }) => eachBatch(eachBatchPayload({ topic: 'elsewhere' }));
  const primary = new Error('report callback failure');
  let reports = 0;
  await assert.rejects(runKafkaJsSink(wrongTopic, runnerSink(), {
    onError() { reports += 1; throw primary; },
  }), (error) => error.code === 'INVALID_ARGUMENT');
  assert.equal(reports, 1);
  assert.equal(wrongTopic.disconnectCalls, 1);
});

test('KafkaJS listener registration supports removal APIs and rejects unremovable listeners', async () => {
  const sink = runnerSink();
  const events = { GROUP_JOIN: 'join' };
  const viaOff = new RunnerConsumer({ events, listenerReturn: false });
  viaOff.stop = undefined;
  viaOff.runImpl = async () => { await viaOff.emit('join', { payload: { memberAssignment: { orders: [] } } }); };
  await runKafkaJsSink(viaOff, sink);
  assert.equal(viaOff.listeners.get('join').length, 0);

  const viaRemove = new RunnerConsumer({ events, listenerReturn: false });
  viaRemove.stop = undefined;
  viaRemove.off = undefined;
  viaRemove.runImpl = async () => { await viaRemove.emit('join', { memberAssignment: { orders: [] } }); };
  await runKafkaJsSink(viaRemove, sink);
  assert.equal(viaRemove.listeners.get('join').length, 0);

  const unsupported = new RunnerConsumer({ events, listenerReturn: false });
  unsupported.stop = undefined;
  unsupported.off = undefined;
  unsupported.removeListener = undefined;
  await assert.rejects(runKafkaJsSink(unsupported, sink), (error) => error.code === 'INVALID_ARGUMENT');
  assert.equal(unsupported.disconnectCalls, 1);
});

test('KafkaJS group and batch events validate payloads and track rebalances', async () => {
  const events = {
    GROUP_JOIN: 'join',
    REBALANCING: 'rebalance',
    END_BATCH_PROCESS: 'batch_end',
    CRASH: 'crash',
  };
  const consumer = new RunnerConsumer({ events });
  const controller = new AbortController();
  let assignments = 0;
  let lastAssignment;
  let processed = 0;
  const sink = runnerSink({
    async processBatch() {
      processed += 1;
      const cp = checkpoint('sink', new Map([[0, 1n]]));
      return {
        source: { topic: 'orders' },
        statuses: new Map([['sink', { checkpoint: cp }]]),
        targetOffsets: new Map([[0, 1n]]),
        safeOffsets: new Map([[0, 1n]]),
      };
    },
  });
  consumer.runImpl = async ({ eachBatch }) => {
    for (const malformed of [
      null,
      { payload: null, memberAssignment: [] },
      { payload: { memberAssignment: [] } },
      { payload: { memberAssignment: { orders: 'bad' } } },
    ]) await consumer.emit('join', malformed);
    await consumer.emit('join', { payload: { memberAssignment: { orders: [0, -1, '1', 1.5] } } });
    await eachBatch(eachBatchPayload({ offset: '0', fetchedOffset: '0' }));
    await consumer.emit('batch_end', null);
    await consumer.emit('batch_end', { payload: 'bad' });
    await consumer.emit('batch_end', { payload: { topic: 'other', partition: 0, lastOffset: '0', batchSize: 1 } });
    await consumer.emit('batch_end', { payload: { topic: 'orders', partition: '0', lastOffset: '0', batchSize: 1 } });
    await consumer.emit('batch_end', { payload: { topic: 'orders', partition: 0, firstOffset: '0', lastOffset: '0', batchSize: 1 } });
    await consumer.emit('batch_end', { payload: { topic: 'orders', partition: 9, lastOffset: '0', batchSize: 1 } });
    await consumer.emit('rebalance');
    await consumer.emit('crash', { payload: null });
    await consumer.emit('crash', null);
    await consumer.emit('crash', { payload: { restart: true } });
    controller.abort();
  };
  await runKafkaJsSink(consumer, sink, {
    signal: controller.signal,
    maxBatchWaitMs: 0,
    onAssignment(starts) { assignments += 1; lastAssignment = [...starts.keys()]; },
  });
  assert.equal(assignments, 5);
  assert.deepEqual(lastAssignment, [0]);
  assert.equal(processed, 1);
  assert.equal(consumer.stopCalls, 1);
  for (const event of Object.values(events)) assert.equal(consumer.listeners.get(event).length, 0);
});

test('KafkaJS runner handles fatal assignment errors and fallback crash errors', async () => {
  const nonfatalConsumer = new RunnerConsumer({ events: { GROUP_JOIN: 'join' } });
  const nonfatalController = new AbortController();
  nonfatalConsumer.runImpl = async () => {
    await nonfatalConsumer.emit('join', { payload: { memberAssignment: { orders: [0] } } });
  };
  await runKafkaJsSink(nonfatalConsumer, runnerSink(), {
    signal: nonfatalController.signal,
    onAssignment() {
      nonfatalController.abort();
      throw new Error('nonfatal assignment callback');
    },
  });

  const events = { GROUP_JOIN: 'join', CRASH: 'crash' };
  const assignmentConsumer = new RunnerConsumer({ events });
  const controller = new AbortController();
  let checkpointCalls = 0;
  const fatal = new KafkaLakehouseError('INVALID_ARGUMENT', 'assignment is invalid');
  const sink = runnerSink({
    async checkpoints() {
      checkpointCalls += 1;
      if (checkpointCalls === 2) throw fatal;
      return new Map([['sink', checkpoint('sink')]]);
    },
  });
  assignmentConsumer.runImpl = async () => {
    await assignmentConsumer.emit('join', { payload: { memberAssignment: { orders: [0] } } });
  };
  await assert.rejects(runKafkaJsSink(assignmentConsumer, sink, {
    signal: controller.signal,
    onError() { throw new Error('report failed'); },
  }), (error) => error === fatal);
  assert.equal(assignmentConsumer.disconnectCalls, 1);

  const crashConsumer = new RunnerConsumer({ events: { CRASH: 'crash' } });
  const crashController = new AbortController();
  crashConsumer.runImpl = async () => {
    await crashConsumer.emit('crash', { payload: { restart: false } });
  };
  await assert.rejects(runKafkaJsSink(crashConsumer, runnerSink(), { signal: crashController.signal }),
    /non-retriable failure/u);

  const nestedConsumer = new RunnerConsumer({ events: { GROUP_JOIN: 'join' } });
  const nestedController = new AbortController();
  const nested = new SinkFanoutError(new Map([['sink', {
    sink: 'sink', confirmed: false, error: new KafkaLakehouseError('WRITER_FENCED', 'fenced'),
  }]]));
  let nestedCheckpoints = 0;
  const nestedSink = runnerSink({
    async checkpoints() {
      nestedCheckpoints += 1;
      if (nestedCheckpoints === 2) throw nested;
      return new Map([['sink', checkpoint('sink')]]);
    },
  });
  nestedConsumer.runImpl = async () => {
    await nestedConsumer.emit('join', { payload: { memberAssignment: { orders: [0] } } });
  };
  await assert.rejects(runKafkaJsSink(nestedConsumer, nestedSink, { signal: nestedController.signal }),
    (error) => error === nested);
});

test('KafkaJS runner refreshes a changed topic identity and reports behind offsets', async () => {
  let sourceReads = 0;
  const changedSource = { topic: 'orders', groupId: 'orders-group', topicIdentity: 'incarnation-2', sourceId: 'orders' };
  const sink = runnerSink({
    async resolveSource() {
      sourceReads += 1;
      return sourceReads === 1
        ? { topic: 'orders', groupId: 'orders-group', topicIdentity: 'incarnation-1', sourceId: 'orders' }
        : changedSource;
    },
    async checkpoints() { return new Map([['sink', checkpoint('sink', new Map([[0, 6n]]))]]); },
  });
  const consumer = new RunnerConsumer();
  consumer.stop = undefined;
  consumer.runImpl = async ({ eachBatch }) => eachBatch(eachBatchPayload({ offset: '0', fetchedOffset: '0' }));
  let refreshedAssignment;
  await runKafkaJsSink(consumer, sink, {
    maxBatchWaitMs: 0,
    initialOffsets: new Map([[0, 4n]]),
    onAssignment(starts) { refreshedAssignment = [...starts]; },
  });
  assert.equal(consumer.seeks[0].offset, '6');
  assert.deepEqual(refreshedAssignment, [[0, 6n]]);

  const latestConsumer = new RunnerConsumer();
  latestConsumer.stop = undefined;
  let batchCalls = 0;
  latestConsumer.runImpl = async ({ eachBatch }) => {
    for (let index = 0; index < 2; index += 1) {
      batchCalls += 1;
      await eachBatch(eachBatchPayload({ offset: '0', fetchedOffset: '0' }));
    }
  };
  await assert.rejects(runKafkaJsSink(latestConsumer, runnerSink(), {
    initialOffset: 'latest',
    fetchOffsetBounds: async () => [{ partition: 0, low: 0n, high: 10n }],
  }), (error) => error.code === 'BROKER_OFFSET_BEHIND');
  assert.equal(batchCalls, 2);
});

test('KafkaJS runner skips a fresh identity lookup and refreshes identity during assignment', async () => {
  let reads = 0;
  const initial = { topic: 'orders', groupId: 'orders-group', topicIdentity: 'incarnation-1', sourceId: 'orders' };
  const changed = { ...initial, topicIdentity: 'incarnation-2' };
  const sink = runnerSink({
    async resolveSource() { reads += 1; return reads === 1 ? initial : changed; },
  });
  const consumer = new RunnerConsumer();
  consumer.stop = undefined;
  consumer.runImpl = async ({ eachBatch }) => eachBatch(eachBatchPayload());
  await runKafkaJsSink(consumer, sink, { maxBatchWaitMs: 0, sourceIdentityCheckIntervalMs: 60_000 });
  assert.equal(reads, 1);

  let assignmentReads = 0;
  const assignedSink = runnerSink({
    async resolveSource() { assignmentReads += 1; return assignmentReads === 1 ? initial : changed; },
  });
  const assignedConsumer = new RunnerConsumer({ events: { GROUP_JOIN: 'join' } });
  assignedConsumer.stop = undefined;
  assignedConsumer.runImpl = async ({ eachBatch }) => {
    await assignedConsumer.emit('join', { payload: { memberAssignment: { orders: [0] } } });
    await eachBatch(eachBatchPayload());
  };
  let assignedIdentity;
  await runKafkaJsSink(assignedConsumer, assignedSink, {
    maxBatchWaitMs: 0,
    sourceIdentityCheckIntervalMs: 60_000,
    onAssignment(starts) { assignedIdentity = [...starts]; },
  });
  assert.equal(assignmentReads, 2);
  assert.deepEqual(assignedIdentity, [[0, 0n]]);
});

test('KafkaJS runner ignores stale assignment work after rebalance', async () => {
  const events = { GROUP_JOIN: 'join', REBALANCING: 'rebalance' };
  const consumer = new RunnerConsumer({ events });
  consumer.stop = undefined;
  let releaseBounds;
  let boundsStarted;
  const started = new Promise((resolve) => { boundsStarted = resolve; });
  const bounds = new Promise((resolve) => { releaseBounds = resolve; });
  consumer.runImpl = async () => {
    const joining = consumer.emit('join', { payload: { memberAssignment: { orders: [0] } } });
    await started;
    await consumer.emit('rebalance');
    releaseBounds([{ partition: 0, low: 0n, high: 1n }]);
    await joining;
  };
  await runKafkaJsSink(consumer, runnerSink(), {
    fetchOffsetBounds: async () => { boundsStarted(); return bounds; },
  });
  assert.deepEqual(consumer.seeks, []);

  const checkpointConsumer = new RunnerConsumer({ events });
  checkpointConsumer.stop = undefined;
  let releaseCheckpoints;
  let announceCheckpointWait;
  const checkpointWaitStarted = new Promise((resolve) => { announceCheckpointWait = resolve; });
  const checkpointWait = new Promise((resolve) => { releaseCheckpoints = resolve; });
  let checkpointReads = 0;
  const checkpointSink = runnerSink({
    async checkpoints() {
      checkpointReads += 1;
      if (checkpointReads === 2) {
        announceCheckpointWait();
        return checkpointWait;
      }
      return new Map([['sink', checkpoint('sink')]]);
    },
  });
  checkpointConsumer.runImpl = async () => {
    const joining = checkpointConsumer.emit('join', { payload: { memberAssignment: { orders: [0] } } });
    await checkpointWaitStarted;
    await checkpointConsumer.emit('rebalance');
    releaseCheckpoints(new Map([['sink', checkpoint('sink')]]));
    await joining;
  };
  await runKafkaJsSink(checkpointConsumer, checkpointSink);
  assert.deepEqual(checkpointConsumer.seeks, []);

  const staleConsumer = new RunnerConsumer({ events });
  staleConsumer.stop = undefined;
  let releaseIdentity;
  let identityStarted;
  const identityReady = new Promise((resolve) => { identityStarted = resolve; });
  const identity = new Promise((resolve) => { releaseIdentity = resolve; });
  let sourceReads = 0;
  const staleSink = runnerSink({
    async resolveSource() {
      sourceReads += 1;
      if (sourceReads === 1) return { topic: 'orders', groupId: 'orders-group', topicIdentity: 'incarnation-1', sourceId: 'orders' };
      identityStarted();
      return identity;
    },
  });
  staleConsumer.runImpl = async () => {
    const joining = staleConsumer.emit('join', { payload: { memberAssignment: { orders: [0] } } });
    await identityReady;
    await staleConsumer.emit('rebalance');
    releaseIdentity({ topic: 'orders', groupId: 'orders-group', topicIdentity: 'incarnation-2', sourceId: 'orders' });
    await joining;
  };
  await runKafkaJsSink(staleConsumer, staleSink);
  assert.equal(staleConsumer.seeks.length, 0);
});

test('KafkaJS runner settles abort before a late fatal event and reports nonfatal batch errors', async () => {
  const consumer = new RunnerConsumer({ events: { CRASH: 'crash' } });
  const controller = new AbortController();
  consumer.runImpl = async () => {
    setImmediate(async () => {
      controller.abort();
      await consumer.emit('crash', { payload: { restart: false, error: new Error('late crash') } });
    });
  };
  await runKafkaJsSink(consumer, runnerSink(), { signal: controller.signal });

  const nonfatalConsumer = new RunnerConsumer();
  const nonfatalController = new AbortController();
  nonfatalConsumer.runImpl = async ({ eachBatch }) => eachBatch(eachBatchPayload());
  const transient = new Error('bounds are temporarily unavailable');
  await assert.rejects(runKafkaJsSink(nonfatalConsumer, runnerSink(), {
    signal: nonfatalController.signal,
    fetchOffsetBounds: async () => { throw transient; },
  }), (error) => error === transient);
});

test('KafkaJS runner returns on lifecycle changes and realigns a missed seek', async () => {
  const consumer = new RunnerConsumer({ events: {
    GROUP_JOIN: 'join', REBALANCING: 'rebalance', END_BATCH_PROCESS: 'batch_end', CRASH: 'crash',
  } });
  const controller = new AbortController();
  consumer.connect = async () => { controller.abort(); };
  await runKafkaJsSink(consumer, runnerSink(), { signal: controller.signal });
  assert.equal(consumer.stopCalls, 1);
  assert.equal(consumer.disconnectCalls, 1);
  for (const event of Object.values(consumer.events)) assert.equal(consumer.listeners.get(event).length, 0);

  const beforeBounds = new RunnerConsumer();
  beforeBounds.stop = undefined;
  let runningCalls = 0;
  beforeBounds.runImpl = async ({ eachBatch }) => eachBatch({
    batch: { topic: 'orders', partition: 0, messages: [{ offset: '0' }] },
    isRunning: () => { runningCalls += 1; return runningCalls < 3; },
    isStale: () => false,
    resolveOffset() {},
    async heartbeat() {},
  });
  await runKafkaJsSink(beforeBounds, runnerSink());

  const afterIdentityRefresh = new RunnerConsumer();
  afterIdentityRefresh.stop = undefined;
  let identityRunningCalls = 0;
  afterIdentityRefresh.runImpl = async ({ eachBatch }) => eachBatch({
    batch: { topic: 'orders', partition: 0, messages: [{ offset: '0' }] },
    isRunning: () => { identityRunningCalls += 1; return identityRunningCalls === 1; },
    isStale: () => false,
    resolveOffset() {},
    async heartbeat() {},
  });
  await runKafkaJsSink(afterIdentityRefresh, runnerSink());

  const afterHeartbeat = new RunnerConsumer();
  afterHeartbeat.stop = undefined;
  let heartbeatChecks = 0;
  afterHeartbeat.runImpl = async ({ eachBatch }) => eachBatch({
    batch: { topic: 'orders', partition: 0, messages: [{ offset: '0' }] },
    isRunning: () => { heartbeatChecks += 1; return heartbeatChecks < 4; },
    isStale: () => false,
    resolveOffset() {},
    async heartbeat() {},
  });
  await runKafkaJsSink(afterHeartbeat, runnerSink());

  const seekConsumer = new RunnerConsumer();
  seekConsumer.stop = undefined;
  seekConsumer.runImpl = async ({ eachBatch }) => eachBatch(eachBatchPayload({ offset: '5', fetchedOffset: '5' }));
  const seekSink = runnerSink({
    async checkpoints() { return new Map([['sink', checkpoint('sink', new Map([[0, 0n]]))]]); },
  });
  await runKafkaJsSink(seekConsumer, seekSink);
  assert.deepEqual(seekConsumer.seeks, [{ topic: 'orders', partition: 0, offset: '0' }]);
});

test('KafkaJS runner discards stale identity refresh results', async () => {
  const events = { GROUP_JOIN: 'join', REBALANCING: 'rebalance' };
  const initial = { topic: 'orders', groupId: 'orders-group', topicIdentity: 'incarnation-1', sourceId: 'orders' };
  const changed = { ...initial, topicIdentity: 'incarnation-2' };

  for (const pendingStep of ['checkpoints', 'bounds']) {
    const consumer = new RunnerConsumer({ events });
    consumer.stop = undefined;
    let resolvePending;
    let announceStarted;
    const started = new Promise((resolve) => { announceStarted = resolve; });
    const pending = new Promise((resolve) => { resolvePending = resolve; });
    let sourceReads = 0;
    let checkpointReads = 0;
    const sink = runnerSink({
      async resolveSource() {
        sourceReads += 1;
        return sourceReads === 1 ? initial : changed;
      },
      async checkpoints() {
        checkpointReads += 1;
        if (pendingStep === 'checkpoints' && checkpointReads === 2) {
          announceStarted();
          return pending;
        }
        return new Map([['sink', checkpoint('sink', new Map([[0, 4n]]))]]);
      },
    });
    consumer.runImpl = async ({ eachBatch }) => {
      if (pendingStep === 'checkpoints') {
        const processing = eachBatch(eachBatchPayload());
        await started;
        await consumer.emit('rebalance');
        resolvePending(new Map([['sink', checkpoint('sink', new Map([[0, 4n]]))]]));
        await processing;
        return;
      }
      const processing = eachBatch(eachBatchPayload());
      await started;
      await consumer.emit('rebalance');
      resolvePending([{ partition: 0, low: 0n, high: 5n }]);
      await processing;
    };
    const options = pendingStep === 'bounds'
      ? { fetchOffsetBounds: async () => { announceStarted(); return pending; } }
      : {};
    await runKafkaJsSink(consumer, sink, options);
    assert.deepEqual(consumer.seeks, []);
  }
});

test('KafkaJS runner drops queued joins and stale assignment errors', async () => {
  const events = { GROUP_JOIN: 'join', REBALANCING: 'rebalance' };
  const consumer = new RunnerConsumer({ events });
  consumer.stop = undefined;
  let assignmentCalls = 0;
  consumer.runImpl = async () => {
    const assignment = { payload: { memberAssignment: { orders: [0] } } };
    const first = consumer.emit('join', assignment);
    const second = consumer.emit('join', assignment);
    await Promise.all([first, second]);
  };
  await runKafkaJsSink(consumer, runnerSink(), {
    onAssignment() { assignmentCalls += 1; },
  });
  assert.equal(assignmentCalls, 1);

  const stale = new RunnerConsumer({ events });
  stale.stop = undefined;
  let rejectAssignment;
  let onAssignmentStarted;
  const started = new Promise((resolve) => { onAssignmentStarted = resolve; });
  const assignmentFailure = new Promise((_, reject) => { rejectAssignment = reject; });
  stale.runImpl = async () => {
    const joining = stale.emit('join', { payload: { memberAssignment: { orders: [0] } } });
    await started;
    await stale.emit('rebalance');
    rejectAssignment(new Error('stale assignment callback'));
    await joining;
  };
  await runKafkaJsSink(stale, runnerSink(), {
    async onAssignment() { onAssignmentStarted(); return assignmentFailure; },
  });
});

test('KafkaJS runner treats sink fanout failures as fatal for managed consumers', async () => {
  const consumer = new RunnerConsumer();
  const controller = new AbortController();
  const fatal = new SinkFanoutError(new Map([['sink', {
    sink: 'sink', confirmed: false, error: new KafkaLakehouseError('WRITER_FENCED', 'writer fenced'),
  }]]));
  const sink = runnerSink({ async processBatch() { throw fatal; } });
  consumer.runImpl = async ({ eachBatch }) => eachBatch(eachBatchPayload());
  await assert.rejects(runKafkaJsSink(consumer, sink, { signal: controller.signal, maxBatchWaitMs: 0 }),
    (error) => error === fatal);
});

test('managed consumers stop before KafkaJS can retry a batch that needs checkpoint review', async () => {
  for (const error of [
    new Error('lost response', { cause: { icebergCode: 'COMMIT_STATE_UNKNOWN' } }),
    new AggregateError([new Error('timeout'), new KafkaLakehouseError('TOPIC_RECREATED', 'new topic')]),
    new Error('refresh failed', { cause: { code: 'OFFSET_REGRESSION' } }),
    new Error('wrong destination', { cause: { code: 'CHECKPOINT_SINK_MISMATCH' } }),
    new Error('history unavailable', { cause: { code: 'CHECKPOINT_EXPIRED' } }),
    new Error('lost acknowledgement', { cause: { code: 'SINK_COMMIT_FAILED' } }),
    new DOMException('cancelled', 'AbortError'),
  ]) {
    const consumer = new RunnerConsumer();
    const failure = new SinkFanoutError(new Map([['sink', {
      sink: 'sink', confirmed: false, error,
    }]]));
    const sink = runnerSink({ async processBatch() { throw failure; } });
    consumer.runImpl = async ({ eachBatch }) => {
      // KafkaJS can retry errors thrown back to its fetch loop.
      await assert.doesNotReject(eachBatch(eachBatchPayload()));
    };
    await assert.rejects(runKafkaJsSink(consumer, sink, {
      signal: new AbortController().signal, maxBatchWaitMs: 0,
    }), (error) => error === failure);
    assert.deepEqual(consumer.commits, []);
    assert.equal(consumer.stopCalls, 1);
  }
});

test('KafkaJS cleanup continues when event listeners cannot be removed', async () => {
  const consumer = new RunnerConsumer({ events: {
    GROUP_JOIN: 'join', REBALANCING: 'rebalance', END_BATCH_PROCESS: 'batch_end', CRASH: 'crash',
  } });
  const controller = new AbortController();
  consumer.on = function (event, listener) {
    const list = this.listeners.get(event) ?? [];
    list.push(listener);
    this.listeners.set(event, list);
    return () => { throw new Error(`remove ${event}`); };
  };
  consumer.runImpl = async () => { controller.abort(); };
  await assert.rejects(runKafkaJsSink(consumer, runnerSink(), { signal: controller.signal }), /remove join/u);
  assert.equal(consumer.disconnectCalls, 1);
});
