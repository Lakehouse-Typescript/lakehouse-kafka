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

function containsError(error: unknown, matches: (value: unknown) => boolean): boolean {
  const seen = new Set<unknown>();
  const pending = [error];
  while (pending.length > 0) {
    const current = pending.pop();
    if ((typeof current !== 'object' && typeof current !== 'function') ||
      current === null || seen.has(current)) continue;
    seen.add(current);
    if (matches(current)) return true;
    pending.push(errorProperty(current, 'cause'));
    const name = errorProperty(current, 'name');
    const errors = errorProperty(current, 'errors');
    if (name === 'AggregateError' && Array.isArray(errors)) {
      for (const nested of errors) pending.push(nested);
    }
    const statuses = errorProperty(current, 'statuses');
    if (name === 'SinkFanoutError' && statuses instanceof Map) {
      for (const status of statuses.values()) {
        if (errorProperty(status, 'confirmed') !== true) {
          pending.push(errorProperty(status, 'error'));
        }
      }
    }
  }
  return false;
}

export function hasWriteOutcome(error: unknown, ...codes: readonly string[]): boolean {
  return containsError(error, (current) =>
    ['code', 'deltaCode', 'icebergCode', 'sqlCode'].some((key) => {
      const code = errorProperty(current, key);
      return typeof code === 'string' && codes.includes(code);
    }));
}

export function hasUnknownWriteOutcome(error: unknown): boolean {
  return hasWriteOutcome(error, 'COMMIT_STATE_UNKNOWN', 'FILE_WRITE_STATE_UNKNOWN');
}

// Retrying or skipping the current batch could advance past missing records.
export function requiresCheckpointReview(error: unknown): boolean {
  return hasUnknownWriteOutcome(error) ||
    hasWriteOutcome(error, 'OFFSET_REGRESSION', 'TOPIC_RECREATED', 'CHECKPOINT_SINK_MISMATCH',
      'TABLE_REPLACED', 'WRITER_FENCED', 'INVALID_CHECKPOINT');
}

export function hasAbortCause(error: unknown): boolean {
  return containsError(error, (current) => {
    const name = errorProperty(current, 'name');
    return name === 'AbortError' || name === 'AbortErrorException' ||
      errorProperty(current, 'code') === 'ABORT_ERR';
  });
}
