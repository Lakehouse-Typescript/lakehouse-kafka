import { KafkaLakehouseError } from './errors.js';
import { SinkFanoutError } from './coordinator.js';
import { errorProperty as property, hasAbortCause, requiresCheckpointReview } from './write-outcome.js';

export interface DestinationRetryOptions {
  /** Retries after the first attempt. Omit to retry transient failures until the runner stops. */
  readonly maxRetries?: number;
  /** Delay before the first retry. Defaults to 500 ms. */
  readonly initialBackoffMs?: number;
  /** Maximum retry delay. Defaults to 30 seconds. */
  readonly maxBackoffMs?: number;
  /** Override the built-in transient error check for custom sink errors. */
  readonly shouldRetry?: (error: unknown) => boolean;
}

export interface DestinationRetryEvent {
  readonly error: unknown;
  /** Retry number, starting at 1. */
  readonly retry: number;
  readonly delayMs: number;
}

export interface ResolvedDestinationRetryOptions {
  readonly maxRetries: number | undefined;
  readonly initialBackoffMs: number;
  readonly maxBackoffMs: number;
  readonly shouldRetry: (error: unknown) => boolean;
}

const retryableNetworkCodes = new Set([
  'ECONNABORTED',
  'ECONNREFUSED',
  'ECONNRESET',
  'EHOSTUNREACH',
  'EPIPE',
  'ETIMEDOUT',
  'EAI_AGAIN',
  'ENETDOWN',
  'ENETUNREACH',
  'ESOCKETTIMEDOUT',
  'UND_ERR_BODY_TIMEOUT',
  'UND_ERR_CONNECT_TIMEOUT',
  'UND_ERR_HEADERS_TIMEOUT',
  'UND_ERR_SOCKET',
]);

const retryableServiceCodes = new Set([
  'COMMIT_CONFLICT',
  'DELTA_COMMIT_CONFLICT',
  'DEADLINE_EXCEEDED',
  'INTERNAL_ERROR',
  'REQUEST_TIMED_OUT',
  'RESOURCE_EXHAUSTED',
  'INTERNAL_SERVER_ERROR',
  'InternalError',
  'InternalServerError',
  'OperationAborted',
  'RATE_LIMIT_EXCEEDED',
  'RequestLimitExceeded',
  'ServiceUnavailable',
  'SERVICE_UNAVAILABLE',
  'SlowDown',
  'Throttling',
  'ThrottlingException',
  'THROTTLED',
  'TooManyRequestsException',
  'UNAVAILABLE',
]);

const retryableHttpStatuses = new Set([408, 409, 425, 429, 500, 502, 503, 504]);

function httpStatus(value: unknown): number | undefined {
  const candidates = [
    property(value, 'status'),
    property(value, 'statusCode'),
    property(value, 'httpStatusCode'),
    property(property(value, '$metadata'), 'httpStatusCode'),
  ];
  for (const candidate of candidates) {
    const status = typeof candidate === 'number'
      ? candidate
      : typeof candidate === 'string' && /^\d{3}$/.test(candidate)
        ? Number(candidate)
        : undefined;
    if (status !== undefined && Number.isSafeInteger(status) && status >= 100 && status <= 599) {
      return status;
    }
  }
  return undefined;
}

function fanoutStatuses(error: unknown): ReadonlyMap<unknown, unknown> | undefined {
  if (error instanceof SinkFanoutError) return error.statuses;
  if (property(error, 'name') !== 'SinkFanoutError') return;
  const statuses = property(error, 'statuses');
  return statuses instanceof Map ? statuses : undefined;
}

function hasNonRetryableCondition(error: unknown, seen = new Set<object>()): boolean {
  if ((typeof error !== 'object' && typeof error !== 'function') || error === null || seen.has(error)) {
    return false;
  }
  seen.add(error);

  const statuses = fanoutStatuses(error);
  if (statuses) {
    for (const status of statuses.values()) {
      if (property(status, 'confirmed') !== true &&
        hasNonRetryableCondition(property(status, 'error'), seen)) {
        return true;
      }
    }
  }

  if (hasAbortCause(error) || requiresCheckpointReview(error)) {
    return true;
  }

  const errors = property(error, 'errors');
  if (property(error, 'name') === 'AggregateError' && Array.isArray(errors) &&
    errors.some((nested: unknown) => hasNonRetryableCondition(nested, seen))) {
    return true;
  }

  const cause = property(error, 'cause');
  return cause !== undefined && hasNonRetryableCondition(cause, seen);
}

function isTransientError(error: unknown, seen = new Set<object>()): boolean {
  if ((typeof error !== 'object' && typeof error !== 'function') || error === null || seen.has(error)) {
    return false;
  }
  seen.add(error);

  const name = property(error, 'name');
  if (name === 'AbortError' || name === 'AbortErrorException') {return false;}

  const codeValues = [
    property(error, 'code'),
    property(error, 'deltaCode'),
    property(error, 'icebergCode'),
    property(error, 'sqlCode'),
    name,
  ];
  if (codeValues.includes('COMMIT_STATE_UNKNOWN')) {return false;}

  const numericCode = property(error, 'code');
  const status = httpStatus(error) ?? (typeof numericCode === 'number' &&
    Number.isSafeInteger(numericCode) && numericCode >= 100 && numericCode <= 599
    ? numericCode
    : undefined);
  if (status === 409) {
    const typedCodes = ['code', 'deltaCode', 'icebergCode', 'sqlCode']
      .map((key) => property(error, key))
      .filter((code): code is string => typeof code === 'string');
    if (typedCodes.length > 0 && !typedCodes.some((code) =>
      retryableServiceCodes.has(code) || retryableNetworkCodes.has(code))) {
      return false;
    }
  }
  if (status !== undefined && retryableHttpStatuses.has(status)) {
    return true;
  }

  if (name === 'TimeoutError') {return true;}
  if (codeValues.some((code) => typeof code === 'string' && retryableNetworkCodes.has(code))) {
    return true;
  }
  if (codeValues.some((code) => typeof code === 'string' && retryableServiceCodes.has(code))) {
    return true;
  }
  const grpcCode = property(error, 'code');
  if (grpcCode === 4 || grpcCode === 8 || grpcCode === 14) {return true;}

  const cause = property(error, 'cause');
  return cause !== undefined && isTransientError(cause, seen);
}

export function isRetryableDestinationError(error: unknown): boolean {
  if (hasNonRetryableCondition(error)) {
    return false;
  }
  const statuses = fanoutStatuses(error);
  if (statuses) {
    const failed = [...statuses.values()].filter((status) => property(status, 'confirmed') !== true);
    return failed.length > 0 && failed.every((status) =>
      isTransientError(property(status, 'error')));
  }
  return isTransientError(error);
}

export function resolveDestinationRetry(
  options: DestinationRetryOptions = {},
): ResolvedDestinationRetryOptions {
  if (typeof options !== 'object' || options === null || Array.isArray(options)) {
    throw new KafkaLakehouseError('INVALID_ARGUMENT', 'destinationRetry must be an options object');
  }
  const maxRetries = options.maxRetries;
  const initialBackoffMs = options.initialBackoffMs ?? 500;
  const maxBackoffMs = options.maxBackoffMs ?? 30_000;
  if (maxRetries !== undefined && (!Number.isSafeInteger(maxRetries) || maxRetries < 0)) {
    throw new KafkaLakehouseError('INVALID_ARGUMENT', 'destinationRetry.maxRetries must be a non-negative integer');
  }
  if (!Number.isSafeInteger(initialBackoffMs) || initialBackoffMs < 1) {
    throw new KafkaLakehouseError('INVALID_ARGUMENT', 'destinationRetry.initialBackoffMs must be a positive integer');
  }
  if (!Number.isSafeInteger(maxBackoffMs) || maxBackoffMs < initialBackoffMs) {
    throw new KafkaLakehouseError(
      'INVALID_ARGUMENT',
      'destinationRetry.maxBackoffMs must be an integer at least initialBackoffMs',
    );
  }
  if (options.shouldRetry !== undefined && typeof options.shouldRetry !== 'function') {
    throw new KafkaLakehouseError('INVALID_ARGUMENT', 'destinationRetry.shouldRetry must be a function');
  }
  const shouldRetry = options.shouldRetry ?? isRetryableDestinationError;
  return {
    maxRetries,
    initialBackoffMs,
    maxBackoffMs,
    shouldRetry: (error) => !hasNonRetryableCondition(error) && shouldRetry(error),
  };
}
