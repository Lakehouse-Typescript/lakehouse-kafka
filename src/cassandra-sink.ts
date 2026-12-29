import { assertRecordsMatchTopic, candidatesAfterCheckpoint, deduplicateCandidates } from './batch.js';
import { KafkaLakehouseError } from './errors.js';
import { assertOffsetProgress, offsetBigInt } from './offset-utils.js';
import { normalizeWriterEpoch, resolveSinkAdapterSettings, writerEpochError } from './sink-utils.js';
import { SKIPPED_ROW } from './skipped-row.js';
import { deterministicCommitId, resolveSource } from './source-identity.js';
import type { CommitResult, KafkaRecord, KafkaSource, ResolvedKafkaSource, SinkAdapter, SinkCheckpoint } from './types.js';

interface Token {
  readonly tableId: string;
  readonly value: string | null;
}

/** A synchronous keyspace session from @lakehouse-typescript/cassandra-typescript. */
export interface CassandraStreamSession {
  readStreamCheckpoint(table: string, key: string): Token;
  commitStreamBatch(table: string, key: string, expected: Token, nextValue: string,
    statements: readonly { cql: string; params: readonly unknown[] }[]): boolean;
}

export interface CassandraSinkOptions {
  readonly name?: string;
  /** Exact unqualified table name in the session's current keyspace. */
  readonly table: string;
  /** Named row properties to bind to each CQL INSERT, including the primary key. */
  readonly columns: readonly string[];
  /** Persist this ID separately to detect replacement even across process restarts. */
  readonly expectedTableId?: string;
}

function identifier(name: string): string {
  if (typeof name !== 'string' || !name.length || name.includes('\0')) {
    throw new KafkaLakehouseError('INVALID_ARGUMENT', 'Expected a nonempty Cassandra identifier');
  }
  return '"' + name.replaceAll('"', '""') + '"';
}

function encode(source: ResolvedKafkaSource, offsets: ReadonlyMap<number, bigint>, epoch: bigint): string {
  return JSON.stringify({
    v: 1, topic: source.topic, identity: source.topicIdentity, epoch: String(epoch),
    offsets: [...offsets].map(([partition, next]) => [partition, String(next)]),
  });
}

function parse(name: string, source: ResolvedKafkaSource, saved: string | null): SinkCheckpoint {
  const nextOffsets = new Map<number, bigint>();
  if (saved === null) return { sink: name, nextOffsets, writerEpoch: 0n, initialized: false };
  const invalid = () => new KafkaLakehouseError('INVALID_CHECKPOINT', 'Invalid Cassandra checkpoint for ' + name);
  let value;
  try { value = JSON.parse(saved); } catch { throw invalid(); }
  if (value?.v !== 1 || value.topic !== source.topic || typeof value.identity !== 'string' || !value.identity ||
      typeof value.epoch !== 'string' || !/^\d+$/u.test(value.epoch) || !Array.isArray(value.offsets)) throw invalid();
  for (const entry of value.offsets) {
    if (!Array.isArray(entry) || entry.length !== 2 || !Number.isSafeInteger(entry[0]) || entry[0] < 0 ||
      nextOffsets.has(entry[0]) || typeof entry[1] !== 'string' || !/^\d+$/u.test(entry[1])) throw invalid();
    nextOffsets.set(entry[0], BigInt(entry[1]));
  }
  if (value.identity !== source.topicIdentity) {
    throw new KafkaLakehouseError('TOPIC_RECREATED', 'Cassandra checkpoint belongs to a different topic identity');
  }
  return { sink: name, topicIdentity: value.identity, nextOffsets, writerEpoch: BigInt(value.epoch), initialized: true };
}

/** Commit ordered upserts and partition offsets in one embedded Cassandra journal frame. */
export class CassandraSinkAdapter implements SinkAdapter {
  readonly name: string;
  readonly revalidateOnReplay = true;
  private readonly columns: readonly string[];
  private readonly table: string;
  private readonly insert: string;
  private readonly source: KafkaSource;
  private tableId: string | undefined;
  private observed?: { key: string; offsets: ReadonlyMap<number, bigint>; epoch: bigint };

  constructor(private readonly session: CassandraStreamSession, source: KafkaSource, options: CassandraSinkOptions) {
    this.name = resolveSinkAdapterSettings(options, 'cassandra').name;
    this.source = { ...source };
    this.table = options.table;
    this.tableId = options.expectedTableId;
    if (this.tableId !== undefined && (typeof this.tableId !== 'string' || !this.tableId.trim())) {
      throw new KafkaLakehouseError('INVALID_ARGUMENT', 'Expected a nonempty Cassandra table ID');
    }
    if (!Array.isArray(options.columns) || !options.columns.length || new Set(options.columns).size !== options.columns.length) {
      throw new KafkaLakehouseError('INVALID_ARGUMENT', 'Expected unique Cassandra columns');
    }
    this.columns = [...options.columns];
    this.insert = 'INSERT INTO ' + identifier(this.table) + ' (' + this.columns.map(identifier).join(', ') +
      ') VALUES (' + this.columns.map(() => '?').join(', ') + ')';
  }

  private read(source: ResolvedKafkaSource) {
    const key = 'lakehouse-kafka.v1.' + source.sourceId;
    const token = this.session.readStreamCheckpoint(this.table, key);
    this.tableId ??= token.tableId;
    if (token.tableId !== this.tableId) {
      throw new KafkaLakehouseError('TABLE_REPLACED', 'Cassandra table ID changed for ' + this.table);
    }
    const checkpoint = parse(this.name, source, token.value);
    if (this.observed?.key === key) {
      assertOffsetProgress(this.name, this.observed.offsets, checkpoint.nextOffsets);
      if (this.observed.epoch > checkpoint.writerEpoch) {
        throw new KafkaLakehouseError('OFFSET_REGRESSION', 'Cassandra writer epoch moved backwards');
      }
    }
    this.observed = { key, offsets: new Map(checkpoint.nextOffsets), epoch: checkpoint.writerEpoch };
    return { token, key, checkpoint };
  }

  async checkpoint(source?: ResolvedKafkaSource): Promise<SinkCheckpoint> {
    return this.read(source ?? await resolveSource(this.source)).checkpoint;
  }

  async writeBatch(
    records: readonly KafkaRecord[], rows: readonly unknown[], writerEpoch: number | bigint = 0n,
    source?: ResolvedKafkaSource, mappedFrom?: SinkCheckpoint,
  ): Promise<CommitResult> {
    const resolved = source ?? await resolveSource(this.source);
    const epoch = normalizeWriterEpoch(writerEpoch);
    assertRecordsMatchTopic(records, resolved.topic);
    const candidates = deduplicateCandidates(records, rows);
    const { token, key, checkpoint } = this.read(resolved);
    const fenced = writerEpochError(epoch, checkpoint.writerEpoch);
    if (fenced) throw fenced;
    if (mappedFrom) assertOffsetProgress(this.name, mappedFrom.nextOffsets, checkpoint.nextOffsets);
    const pending = candidatesAfterCheckpoint(candidates, checkpoint.nextOffsets);
    const commitId = deterministicCommitId(resolved, records);
    if (!pending.length) return { checkpoint, insertedRows: 0, commitId };

    const offsets = new Map(checkpoint.nextOffsets);
    const statements = [];
    for (const { row, record } of pending) {
      const offset = offsetBigInt(record.offset);
      if (offset < (offsets.get(record.partition) ?? 0n)) {
        throw new KafkaLakehouseError('INVALID_ARGUMENT', 'Cassandra upserts require records in partition offset order');
      }
      offsets.set(record.partition, offset + 1n);
      if (row === SKIPPED_ROW) continue;
      const params = this.columns.map((column) => {
        const value = Object.hasOwn(row, column) ? row[column] : undefined;
        if (value === undefined) throw new KafkaLakehouseError('INVALID_ARGUMENT', 'Missing Cassandra column ' + column);
        return value;
      });
      statements.push({ cql: this.insert, params });
    }
    if (!this.session.commitStreamBatch(this.table, key, token, encode(resolved, offsets, epoch), statements)) {
      throw new KafkaLakehouseError('COMMIT_CONFLICT', 'Cassandra checkpoint changed while mapping ' + this.table);
    }
    this.observed = { key, offsets: new Map(offsets), epoch };
    return {
      checkpoint: { sink: this.name, initialized: true, topicIdentity: resolved.topicIdentity, nextOffsets: offsets, writerEpoch: epoch },
      insertedRows: statements.length,
      commitId,
    };
  }
}
