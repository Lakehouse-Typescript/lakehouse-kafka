/** Reads error fields safely across package and bundle boundaries. */
export function errorProperty(error: unknown, key: string): unknown {
  if ((typeof error !== 'object' && typeof error !== 'function') || error === null) {
    return undefined;
  }
  try {
    return (error as Record<string, unknown>)[key];
  } catch {
    return undefined;
  }
}

export function fanoutStatuses(error: unknown): ReadonlyMap<unknown, unknown> | undefined {
  if (errorProperty(error, 'name') !== 'SinkFanoutError') { return; }
  const statuses = errorProperty(error, 'statuses');
  return statuses instanceof Map ? statuses : undefined;
}

function containsError(error: unknown, matches: (value: unknown, fanout: boolean) => boolean): boolean {
  const seen = new Set<unknown>();
  const pending = [error];
  while (pending.length > 0) {
    const current = pending.pop();
    if ((typeof current !== 'object' && typeof current !== 'function') ||
      current === null || seen.has(current)) { continue; }
    seen.add(current);
    const statuses = fanoutStatuses(current);
    if (matches(current, statuses !== undefined)) { return true; }
    pending.push(errorProperty(current, 'cause'));
    const name = errorProperty(current, 'name');
    const errors = errorProperty(current, 'errors');
    if (name === 'AggregateError' && Array.isArray(errors)) {
      for (const nested of errors) { pending.push(nested); }
    }
    if (statuses) {
      for (const status of statuses.values()) {
        if (errorProperty(status, 'confirmed') !== true) {
          pending.push(errorProperty(status, 'error'));
        }
      }
    }
  }
  return false;
}

const codeFields = ['code', 'deltaCode', 'icebergCode', 'sqlCode'];

export function hasWriteOutcome(error: unknown, ...codes: readonly string[]): boolean {
  return containsError(error, (current) => codeFields.some((key) => {
    const code = errorProperty(current, key);
    return typeof code === 'string' && codes.includes(code);
  }));
}

const stopCodes = new Set([
  'ABORT_ERR', 'COMMIT_STATE_UNKNOWN', 'FILE_WRITE_STATE_UNKNOWN',
  'BROKER_OFFSET_AHEAD', 'BROKER_OFFSET_BEHIND', 'OFFSET_RETENTION_GAP',
  'CHECKPOINT_EXPIRED', 'DELTA_TRANSACTION_RETENTION', 'UNINITIALIZED_TABLE',
  'OFFSET_REGRESSION', 'TOPIC_RECREATED', 'CHECKPOINT_SINK_MISMATCH',
  'OFFSET_GAP', 'PARTITION_BUSY',
  'TABLE_REPLACED', 'WRITER_FENCED', 'INVALID_CHECKPOINT',
]);

/** Neither a retry nor a checkpoint-only skip is safe for these failures. */
export function mustStopDelivery(error: unknown): boolean {
  return containsError(error, (current, fanout) => {
    const name = errorProperty(current, 'name');
    if (name === 'AbortError' || name === 'AbortErrorException') { return true; }
    // A fanout error uses the same code for every failure. Its individual
    // destinations decide whether delivery may continue.
    if (!fanout && errorProperty(current, 'code') === 'SINK_COMMIT_FAILED') { return true; }
    return codeFields.some((key) => {
      const code = errorProperty(current, key);
      return typeof code === 'string' && stopCodes.has(code);
    });
  });
}
