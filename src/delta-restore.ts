import { KafkaLakehouseError } from './errors.js';
import { deltaIdentityPrefix, encodeSegment, legacyDeltaSourcePrefix } from './source-identity.js';
import type { DeltaTableLike, ResolvedKafkaSource } from './types.js';

// This cursor tracks the Delta log version we checked, independently of Kafka offsets.
// Each successful append advances it in the same commit, including after a restart.
export function verificationId(source: ResolvedKafkaSource): string {
  return `kafka-lakehouse-ts-verified-v1|${encodeSegment(source.sourceId)}|${encodeSegment(source.topicIdentity)}`;
}

function unverified(version: bigint, cause?: unknown): KafkaLakehouseError {
  return new KafkaLakehouseError(
    'INVALID_CHECKPOINT',
    `Cannot verify Kafka offsets at Delta version ${version}. Recover the restore history and reconcile the table before replay.`,
    { cause },
  );
}

function restoreTarget(parameters: unknown, version: bigint): bigint {
  const target = parameters && typeof parameters === 'object' && 'version' in parameters
    ? parameters.version : undefined;
  if ((typeof target !== 'string' || !/^\d+$/u.test(target)) &&
    typeof target !== 'bigint' && !(typeof target === 'number' && Number.isSafeInteger(target))) {
    throw unverified(version);
  }
  const parsed = BigInt(target as string | number | bigint);
  if (parsed < 0n || parsed >= version) { throw unverified(version); }
  return parsed;
}

async function verifyRestore<Row extends Record<string, unknown>>(
  table: DeltaTableLike<Row>, source: ResolvedKafkaSource, version: bigint, parameters: unknown,
): Promise<void> {
  if (!table.atVersion) { throw unverified(version); }
  const target = restoreTarget(parameters, version);
  const original = await table.atVersion(target);
  const restored = table.version === version ? table : await table.atVersion(version);
  if (original.version !== target || restored.version !== version ||
    original.metadata?.id !== table.metadata?.id || restored.metadata?.id !== table.metadata?.id) {
    throw unverified(version);
  }
  const prefixes = [deltaIdentityPrefix(source)];
  const legacy = legacyDeltaSourcePrefix(source);
  if (legacy) { prefixes.push(`${legacy}${encodeSegment(source.topicIdentity)}|`); }
  for (const prefix of prefixes) {
    const before = original.transactionVersions(prefix);
    const after = restored.transactionVersions(prefix);
    for (const key of new Set([...before.keys(), ...after.keys()])) {
      if ((before.get(key) ?? 0n) !== (after.get(key) ?? 0n)) { throw unverified(version); }
    }
  }
}

/** Older and external writers can restore files while leaving the old transaction IDs intact. */
export async function verifyDeltaRestores<Row extends Record<string, unknown>>(
  table: DeltaTableLike<Row>, source: ResolvedKafkaSource,
): Promise<void> {
  if (!table.history) { return; }
  const id = verificationId(source);
  const verified = table.transactionVersions(id).get(id) ?? 0n;
  const count = table.version - verified;
  if (count === 0n) { return; }
  if (verified < 0n || count < 0n || count > BigInt(Number.MAX_SAFE_INTEGER)) { throw unverified(table.version); }
  try {
    const history = await table.history({ limit: Number(count) });
    let expected = table.version;
    for (const commit of history) {
      if (commit.version !== expected--) { throw unverified(commit.version); }
      if (commit.operation !== 'RESTORE') { continue; }
      await verifyRestore(table, source, commit.version, commit.operationParameters);
    }
    if (expected !== verified) { throw unverified(expected); }
  } catch (error) {
    if (error instanceof KafkaLakehouseError) { throw error; }
    throw unverified(table.version, error);
  }
}
