import { KafkaLakehouseError } from './errors.js';
import { SinkFanoutError } from './coordinator.js';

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

function property(value: unknown, key: string): unknown {
  if ((typeof value !== 'object' && typeof value !== 'function') || value === null) {
    return undefined;
  }
  try {
    return (value as Record<string, unknown>)[key];
  } catch {
    return undefined;
  }
}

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

function hasNonRetryableCondition(error: unknown, seen = new Set<object>()): boolean {
  if ((typeof error !== 'object' && typeof error !== 'function') || error === null || seen.has(error)) {
    return false;
  }
  seen.add(error);

  if (error instanceof SinkFanoutError) {
    for (const status of error.statuses.values()) {
      if (!status.confirmed && hasNonRetryableCondition(status.error, seen)) {
        return true;
      }
    }
  }

  const name = property(error, 'name');
  const codeValues = [
    property(error, 'code'),
    property(error, 'deltaCode'),
    property(error, 'icebergCode'),
    name,
  ];
  if (name === 'AbortError' || name === 'AbortErrorException' ||
    codeValues.includes('COMMIT_STATE_UNKNOWN')) {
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
    name,
  ];
  if (codeValues.includes('COMMIT_STATE_UNKNOWN')) {return false;}

  const numericCode = property(error, 'code');
  const status = httpStatus(error) ?? (typeof numericCode === 'number' &&
    Number.isSafeInteger(numericCode) && numericCode >= 100 && numericCode <= 599
    ? numericCode
    : undefined);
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
  if (error instanceof SinkFanoutError) {
    const failed = [...error.statuses.values()].filter(({ confirmed }) => !confirmed);
    return failed.length > 0 && failed.every(({ error: sinkError }) =>
      isTransientError(sinkError));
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
