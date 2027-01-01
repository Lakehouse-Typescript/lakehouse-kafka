export type KafkaOffset = string | number | bigint;
export type TopicIdentity = string | (() => string | Promise<string>);
export type KafkaHeaderValue =
  | Uint8Array
  | string
  | null
  | readonly (Uint8Array | string | null)[]
  | undefined;
export type KafkaHeaders = Readonly<Record<string, KafkaHeaderValue>>;

export interface KafkaRecord<Value = unknown> {
  readonly topic: string;
  readonly partition: number;
  readonly offset: KafkaOffset;
  readonly key?: Uint8Array | string | null;
  readonly value: Value;
  readonly timestamp?: string;
  readonly headers?: KafkaHeaders;
}

export interface KafkaSource {
  readonly topic: string;
  readonly groupId: string;
  readonly topicIdentity: TopicIdentity;
  /** Stable checkpoint identity, independent of the Kafka consumer group ID. */
  readonly sourceId?: string;
}

export interface ResolvedKafkaSource {
  readonly topic: string;
  readonly groupId: string;
  readonly topicIdentity: string;
  readonly sourceId: string;
  readonly legacySourceId?: string;
}

export interface SinkCheckpoint {
  readonly sink: string;
  readonly topicIdentity?: string;
  readonly nextOffsets: ReadonlyMap<number, bigint>;
  /** Iceberg offsets published by cherry-pick beyond the safe replay position. */
  readonly pickedOffsets?: ReadonlyMap<number, readonly OffsetRange[]>;
  readonly writerEpoch: bigint;
  readonly initialized: boolean;
}

export interface OffsetRange {
  readonly partition: number;
  readonly firstOffset: bigint;
  readonly nextOffset: bigint;
}

export interface CommitResult {
  readonly checkpoint: SinkCheckpoint;
  readonly insertedRows: number;
  readonly commitId: string;
}

export interface SinkAdapter {
  readonly name: string;
  /** Reload a cached checkpoint before it can confirm a whole partition without a write. */
  readonly revalidateOnReplay?: boolean;
  checkpoint(source: ResolvedKafkaSource): Promise<SinkCheckpoint>;
  writeBatch(
    records: readonly KafkaRecord[],
    rows: readonly unknown[],
    writerEpoch: bigint,
    source: ResolvedKafkaSource,
    /** Checkpoint used to skip mapping covered records. Recheck it before committing. */
    mappedFrom?: SinkCheckpoint,
  ): Promise<CommitResult>;
}

export type RowMapper<Row extends Record<string, unknown>> =
  (record: KafkaRecord, source: ResolvedKafkaSource) =>
    Row | undefined | Promise<Row | undefined>;

export interface SinkBinding {
  readonly adapter: SinkAdapter;
  readonly mapRecord: RowMapper<Record<string, unknown>>;
}

export type TopicResetApproval = (
  previousIdentity: string,
  currentIdentity: string,
) => boolean | Promise<boolean>;

export interface SourceCheckpointOptions {
  readonly acceptTopicReset?: TopicResetApproval;
}

export interface IcebergTableIdentifier {
  readonly namespace: readonly string[];
  readonly name: string;
}

export interface IcebergSnapshotLike {
  readonly 'snapshot-id': bigint | number | string;
  readonly 'parent-snapshot-id'?: bigint | number | string | null;
  readonly summary?: Readonly<Record<string, string>>;
}

export interface IcebergMetadataLike {
  readonly 'table-uuid'?: string;
  readonly 'current-snapshot-id'?: bigint | number | string | null;
  readonly snapshots?: readonly IcebergSnapshotLike[];
  readonly refs?: Readonly<Record<string, { readonly 'snapshot-id': bigint | number | string }>>;
  readonly properties?: Readonly<Record<string, string>>;
}

export interface IcebergAppendOptions {
  readonly commitEmpty?: boolean;
  readonly branch?: string;
  readonly snapshotSummary?: Readonly<Record<string, string>>;
}

export interface IcebergTransactionLike {
  readonly table: { readonly metadata: IcebergMetadataLike };
  updateProperties(updates: Record<string, string>, removals?: readonly string[]): void | Promise<void>;
  append(rows: readonly Record<string, unknown>[], options?: IcebergAppendOptions): Promise<void>;
}

export interface IcebergCatalogLike {
  loadTableMetadata(identifier: IcebergTableIdentifier, options?: { signal: AbortSignal }): Promise<{
    readonly metadata: IcebergMetadataLike;
    readonly metadataLocation?: string;
  }>;
  transaction(
    identifier: IcebergTableIdentifier,
    work: (transaction: IcebergTransactionLike) => void | Promise<void>,
    options?: { readonly retries?: number; readonly verificationSignal?: () => AbortSignal },
  ): Promise<unknown>;
}

/** A catalog that exposes staged local tables, including SQLiteCatalog. */
export interface IcebergLocalTableLike {
  readonly metadata: IcebergMetadataLike;
  append(rows: readonly Record<string, unknown>[], options?: IcebergAppendOptions): Promise<IcebergLocalTableLike>;
  updateProperties(
    updates: Record<string, string>, removals?: readonly string[],
  ): Promise<IcebergLocalTableLike>;
}

export interface IcebergLocalCatalogLike {
  loadTable(identifier: IcebergTableIdentifier): Promise<IcebergLocalTableLike>;
  transaction(
    identifiers: readonly IcebergTableIdentifier[],
    work: (transaction: {
      table(identifier: IcebergTableIdentifier): IcebergLocalTableLike;
    }) => void | Promise<void>,
  ): Promise<unknown>;
}

export interface DeltaAppendOptions {
  readonly transaction: { readonly appId: string; readonly version: bigint };
  readonly retries?: number;
}

export interface DeltaTableLike<Row extends Record<string, unknown> = Record<string, unknown>> {
  readonly version: bigint;
  readonly metadata?: {
    /** Stable Delta table identity across versions, used to detect replacement. */
    readonly id?: string;
    readonly configuration?: Readonly<Record<string, string>>;
  };
  files?(): readonly unknown[];
  latest(): Promise<DeltaTableLike<Row>>;
  transactionVersions(prefix: string): ReadonlyMap<string, bigint>;
  /** Expose the pinned log so an external RESTORE can be verified before replay. */
  history?(options: { limit: number }): Promise<readonly {
    readonly version: bigint;
    readonly operation?: string;
    readonly operationParameters?: unknown;
  }[]>;
  atVersion?(version: bigint): Promise<Pick<DeltaTableLike<Row>, 'version' | 'metadata' | 'transactionVersions'>>;
  append(rows: readonly Row[], options: DeltaAppendOptions): Promise<DeltaTableLike<Row>>;
  /** Commit all rows and markers atomically. Report conflicts without retrying stale rows. */
  appendWithTransactions?(
    rows: readonly Row[], transactions: readonly DeltaAppendOptions['transaction'][],
  ): Promise<DeltaTableLike<Row>>;
}

export interface OffsetBounds {
  readonly partition: number;
  readonly low: bigint;
  readonly high: bigint;
}
