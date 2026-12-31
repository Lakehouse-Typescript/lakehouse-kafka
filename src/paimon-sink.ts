import { randomUUID } from 'node:crypto';
import { assertRecordsMatchTopic, candidatesAfterCheckpoint, deduplicateCandidates } from './batch.js';
import { KafkaLakehouseError } from './errors.js';
import { assertOffsetProgress, assertWriterProgress, offsetBigInt } from './offset-utils.js';
import {
  assertSinkCheckpointInitialized, normalizeWriterEpoch, resolveSinkAdapterSettings,
  waitForConflictRetry, writerEpochError,
} from './sink-utils.js';
import { SKIPPED_ROW } from './skipped-row.js';
import { deterministicCommitId, encodeSegment, resolveSource } from './source-identity.js';
import { encodeStreamCheckpoint, parseStreamCheckpoint } from './stream-checkpoint.js';
import type { CommitResult, KafkaRecord, KafkaSource, ResolvedKafkaSource, SinkAdapter, SinkCheckpoint } from './types.js';
import { errorProperty, mustStopDelivery } from './write-outcome.js';

/** Structural subset of a paimon-typescript Table. Handles pin an immutable snapshot. */
export interface PaimonTableLike {
  readonly snapshotId: number;
  readonly snapshot: { readonly properties?: Readonly<Record<string, string>> } | undefined;
  refresh(): Promise<PaimonTableLike>;
  latestProperty(key: string): Promise<{ readonly snapshotId: number; readonly value: string } | undefined>;
  append(rows: readonly Record<string, unknown>[], options: {
    properties: Record<string, string>; commitEmpty: boolean;
  }): Promise<PaimonTableLike>;
}

export interface PaimonSinkOptions {
  readonly name?: string;
  readonly conflictRetries?: number;
  readonly initialization?: 'empty-table' | 'allow-existing';
  /** Pin the ID from a previous successful write across a process restart. */
  readonly expectedStreamId?: string;
}

/** Publish one offset map and the mapped rows in the same Paimon snapshot. */
export class PaimonSinkAdapter implements SinkAdapter {
  readonly name: string;
  readonly revalidateOnReplay = true;
  private readonly source: KafkaSource;
  private readonly retries: number;
  private readonly initialization: PaimonSinkOptions['initialization'];
  private generation: string | undefined;
  private observed?: { offsets: ReadonlyMap<number, bigint>; epoch: bigint };

  constructor(private readonly table: PaimonTableLike, source: KafkaSource, options: PaimonSinkOptions = {}) {
    const settings = resolveSinkAdapterSettings(options, 'paimon');
    this.name = settings.name;
    this.retries = settings.conflictRetries;
    this.source = { ...source };
    this.initialization = options.initialization;
    this.generation = options.expectedStreamId;
    if (this.generation !== undefined && (typeof this.generation !== 'string' || !this.generation.trim())) {
      throw new KafkaLakehouseError('INVALID_ARGUMENT', 'Expected a nonempty Paimon stream ID');
    }
    if (typeof table.latestProperty !== 'function') {
      throw new KafkaLakehouseError('INVALID_ARGUMENT', 'Use a Paimon table with latestProperty and commitEmpty support');
    }
  }

  get streamId(): string | undefined { return this.generation; }

  private observe(checkpoint: SinkCheckpoint, streamId: string | undefined) {
    if (this.generation !== undefined && streamId !== this.generation) {
      throw new KafkaLakehouseError('TABLE_REPLACED', 'Paimon stream identity changed for ' + this.name);
    }
    if (this.observed) {
      assertOffsetProgress(this.name, this.observed.offsets, checkpoint.nextOffsets);
      if (this.observed.epoch > checkpoint.writerEpoch) {
        throw new KafkaLakehouseError('OFFSET_REGRESSION', 'Paimon writer epoch moved backwards');
      }
    }
    this.generation = streamId;
    this.observed = { offsets: new Map(checkpoint.nextOffsets), epoch: checkpoint.writerEpoch };
  }

  private async read(source: ResolvedKafkaSource) {
    const table = await this.table.refresh();
    if (!Number.isSafeInteger(table?.snapshotId) || table.snapshotId < 0) {
      throw new KafkaLakehouseError('INVALID_CHECKPOINT', 'Invalid Paimon snapshot ID');
    }
    const key = 'lakehouse-kafka.v1.' + encodeSegment(source.sourceId);
    const saved = await table.latestProperty(key).catch((error: unknown) => {
      if (errorProperty(error, 'code') === 'NOT_FOUND') {
        throw new KafkaLakehouseError('CHECKPOINT_EXPIRED', 'Paimon snapshot history is incomplete', { cause: error });
      }
      throw error;
    });
    if (saved !== undefined && (!Number.isSafeInteger(saved?.snapshotId) ||
      saved.snapshotId < 1 || saved.snapshotId > table.snapshotId || typeof saved.value !== 'string')) {
      throw new KafkaLakehouseError('INVALID_CHECKPOINT', 'Invalid Paimon checkpoint property');
    }
    const { streamId, ...checkpoint } = parseStreamCheckpoint('Paimon', this.name, source, saved?.value ?? null);
    this.observe(checkpoint, streamId);
    assertSinkCheckpointInitialized(checkpoint.initialized, table.snapshotId > 0, this.initialization,
      'Paimon table has snapshots');
    return { table, key, checkpoint };
  }

  async checkpoint(source?: ResolvedKafkaSource): Promise<SinkCheckpoint> {
    return (await this.read(source ?? await resolveSource(this.source))).checkpoint;
  }

  async writeBatch(
    records: readonly KafkaRecord[], rows: readonly unknown[], writerEpoch: number | bigint = 0n,
    source?: ResolvedKafkaSource, mappedFrom?: SinkCheckpoint,
  ): Promise<CommitResult> {
    const epoch = normalizeWriterEpoch(writerEpoch);
    // Capture the submitted positions and mapped values once. A retry may see a newer table.
    const candidates = deduplicateCandidates(records, rows).map(({ record, row }) => ({
      record: { topic: record.topic, offset: offsetBigInt(record.offset), partition: record.partition, value: null },
      row: row === SKIPPED_ROW ? SKIPPED_ROW : structuredClone(row),
    } as const));
    const resolved = source ?? await resolveSource(this.source);
    const positions = candidates.map(({ record }) => record);
    assertRecordsMatchTopic(positions, resolved.topic);
    const commitId = deterministicCommitId(resolved, positions);
    for (let attempt = 0; ; attempt++) {
      const { table, key, checkpoint } = await this.read(resolved);
      const fenced = writerEpochError(epoch, checkpoint.writerEpoch);
      if (fenced) { throw fenced; }
      if (mappedFrom) { assertWriterProgress(this.name, mappedFrom, checkpoint); }
      const pending = candidatesAfterCheckpoint(candidates, checkpoint.nextOffsets);
      if (!pending.length) { return { checkpoint, insertedRows: 0, commitId }; }
      const offsets = new Map(checkpoint.nextOffsets);
      const writes = [];
      for (const { record, row } of pending) {
        const offset = offsetBigInt(record.offset);
        if (offset < (offsets.get(record.partition) ?? 0n)) {
          throw new KafkaLakehouseError('INVALID_ARGUMENT', 'Paimon requires records in partition offset order');
        }
        offsets.set(record.partition, offset + 1n);
        if (row !== SKIPPED_ROW) { writes.push(row); }
      }
      const id = this.generation ?? randomUUID();
      const encoded = encodeStreamCheckpoint(resolved, offsets, epoch, id);
      let next: PaimonTableLike;
      try {
        next = await table.append(writes, { properties: { [key]: encoded }, commitEmpty: true });
      } catch (error) {
        if (errorProperty(error, 'code') !== 'CONFLICT' || mustStopDelivery(error)) { throw error; }
        if (attempt >= this.retries) {
          throw new KafkaLakehouseError('COMMIT_CONFLICT', 'Concurrent Paimon snapshot publication', { cause: error });
        }
        await waitForConflictRetry(attempt);
        continue;
      }
      if (!Number.isSafeInteger(next?.snapshotId) || next.snapshotId <= table.snapshotId ||
        next.snapshot?.properties?.[key] !== encoded) {
        throw new KafkaLakehouseError('SINK_COMMIT_FAILED', 'Paimon did not confirm the submitted checkpoint');
      }
      const published = {
        sink: this.name, initialized: true, topicIdentity: resolved.topicIdentity, nextOffsets: offsets, writerEpoch: epoch,
      };
      this.observe(published, id);
      return { checkpoint: published, insertedRows: writes.length, commitId };
    }
  }
}
