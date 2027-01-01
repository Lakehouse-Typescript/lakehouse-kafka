import { deduplicateCandidates } from './batch.js';
import { KafkaLakehouseError } from './errors.js';
import {
  covers, IcebergSinkAdapter, localTransaction, type IcebergSinkOptions,
} from './iceberg-sink.js';
import { isCommitConflict, waitForConflictRetry } from './sink-utils.js';
import { deterministicCommitId } from './source-identity.js';
import { hasWriteOutcome } from './write-outcome.js';
import { CommitVerification, verificationTimeout } from './commit-verification.js';
import type {
  CommitResult, IcebergCatalogLike, IcebergLocalCatalogLike, IcebergTableIdentifier,
  IcebergTransactionLike, KafkaRecord, KafkaSource, ResolvedKafkaSource, SinkBinding,
  SinkCheckpoint,
} from './types.js';

type TableDraft = (identifier: IcebergTableIdentifier) => IcebergTransactionLike;

/** A single catalog that can publish every declared table in one transaction. */
export type AtomicIcebergCatalog = IcebergLocalCatalogLike | (IcebergCatalogLike & {
  transaction(
    identifiers: readonly IcebergTableIdentifier[],
    work: (transaction: { table: TableDraft }) => Promise<void>,
    options: { readonly retries: number; readonly verificationSignal?: () => AbortSignal },
  ): Promise<unknown>;
});

export interface AtomicIcebergTable extends Omit<IcebergSinkOptions, 'conflictRetries' | 'verificationTimeoutMs'> {
  /** Unique name used in progress reports and mapping failures. */
  readonly name: string;
  readonly identifier: IcebergTableIdentifier;
  readonly mapRecord: SinkBinding['mapRecord'];
}

function transaction(
  catalog: AtomicIcebergCatalog,
  identifiers: readonly IcebergTableIdentifier[],
  work: (table: TableDraft) => Promise<void>,
  verification: CommitVerification,
): Promise<unknown> {
  if ('loadTableMetadata' in catalog) {
    // The group owns conflict retries so it can re-read all table checkpoints.
    return catalog.transaction(identifiers, (tx) => {
      if (typeof tx.table !== 'function') {
        throw new KafkaLakehouseError('INVALID_ARGUMENT', 'The catalog must support multi-table transactions');
      }
      return work((id) => tx.table(id));
    }, { retries: 0, verificationSignal: verification.signal });
  }
  return catalog.transaction(identifiers, (tx) => work((id) => localTransaction(tx.table(id))));
}

/** @internal Owns the one transaction boundary shared by all table bindings. */
export class AtomicIcebergWriter {
  private readonly verificationTimeoutMs: number;
  readonly bindings: readonly {
    adapter: IcebergSinkAdapter;
    identifier: IcebergTableIdentifier;
    mapRecord: SinkBinding['mapRecord'];
  }[];

  constructor(
    source: KafkaSource,
    private readonly catalog: AtomicIcebergCatalog,
    tables: readonly AtomicIcebergTable[],
    private readonly conflictRetries: number,
    timeoutMs?: number,
  ) {
    this.verificationTimeoutMs = verificationTimeout(timeoutMs);
    if (typeof catalog?.transaction !== 'function' ||
      (!('loadTableMetadata' in catalog) && typeof catalog.loadTable !== 'function')) {
      throw new KafkaLakehouseError('INVALID_ARGUMENT', 'An Iceberg catalog with transactions is required');
    }
    if (tables.length < 2) {
      throw new KafkaLakehouseError('INVALID_ARGUMENT', 'An atomic write requires at least two Iceberg tables');
    }
    const seen = new Set<string>();
    this.bindings = tables.map(({ identifier, mapRecord, ...options }) => {
      if (!Array.isArray(identifier?.namespace) || !identifier.name ||
        typeof options.name !== 'string' || typeof mapRecord !== 'function') {
        throw new KafkaLakehouseError('INVALID_ARGUMENT', 'Each table needs an identifier, name and mapRecord');
      }
      const id = { namespace: [...identifier.namespace], name: identifier.name };
      const key = JSON.stringify(id);
      if (seen.has(key)) {
        throw new KafkaLakehouseError('INVALID_ARGUMENT', 'Each Iceberg table must appear only once');
      }
      seen.add(key);
      return {
        identifier: id,
        mapRecord,
        adapter: new IcebergSinkAdapter(catalog, id, source, { ...options, conflictRetries }),
      };
    });
  }

  async writeBatch(
    records: readonly KafkaRecord[],
    rowsBySink: ReadonlyMap<string, readonly unknown[]>,
    epoch: bigint,
    source: ResolvedKafkaSource,
    before: ReadonlyMap<string, SinkCheckpoint>,
  ): Promise<CommitResult[]> {
    const commitId = deterministicCommitId(source, records);
    const ids = this.bindings.map(({ identifier }) => identifier);
    const batches = this.bindings.map(({ adapter, identifier }) => ({
      adapter,
      identifier,
      candidates: deduplicateCandidates(records, rowsBySink.get(adapter.name)!),
      mappedFrom: before.get(adapter.name),
    }));
    for (let attempt = 0; ; attempt++) {
      const results: CommitResult[] = [];
      const verification = new CommitVerification(this.verificationTimeoutMs);
      try {
        await transaction(this.catalog, ids, async (table) => {
          // Finish each draft before starting the next. An exception must not
          // leave another write running after the catalog closes the transaction.
          for (const { adapter, identifier, candidates, mappedFrom } of batches) {
            const draft = table(identifier);
            const result = await adapter.stageBatch(
              draft, candidates, epoch, source, commitId, 'atomic', mappedFrom,
            );
            if (!covers(result.checkpoint, records)) {
              throw new KafkaLakehouseError(
                'INVALID_CHECKPOINT', `Iceberg table ${adapter.name} did not cover the batch`,
              );
            }
            results.push(result);
          }
        }, verification);
        if (results.length !== batches.length) {
          throw new KafkaLakehouseError('INVALID_CHECKPOINT', 'Incomplete Iceberg transaction');
        }
        for (const [index, { adapter }] of batches.entries()) {
          adapter.confirmCheckpoint(source, results[index]!.checkpoint);
        }
        return results;
      } catch (error) {
        if (hasWriteOutcome(error, 'COMMIT_STATE_UNKNOWN')) {
          // Preserve the original unknown outcome even if the verification read fails.
          const observed = await verification.check((signal) =>
            Promise.all(this.bindings.map(async ({ adapter }) => ({
              checkpoint: (await adapter.readPoint(source, signal)).checkpoint, insertedRows: 0, commitId,
            }))));
          if (observed?.every(({ checkpoint }) => covers(checkpoint, records))) return observed;
          throw error;
        }
        if (!isCommitConflict(error) || attempt >= this.conflictRetries) throw error;
        await waitForConflictRetry(attempt);
      } finally {
        verification.close();
      }
    }
  }
}
