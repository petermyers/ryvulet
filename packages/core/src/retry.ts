import { HttpError } from './fetch.ts';

/**
 * Whether an AWS (or {@link HttpError}) error is worth retrying: throttling, transient
 * (timeouts, dropped connections) or a server error. Mirrors the AWS SDK's own error classification, without
 * depending on it.
 */
export function isRetryableError(error: unknown): boolean {
  if (typeof error !== 'object' || error === null) return false;
  const e = error as { name?: string; code?: string; $retryable?: unknown; $metadata?: { httpStatusCode?: number } };
  const status = e.$metadata?.httpStatusCode ?? (error instanceof HttpError ? error.status : undefined);
  return (
    e.$retryable !== undefined ||
    THROTTLING.has(e.name ?? '') ||
    TRANSIENT.has(e.name ?? '') ||
    NETWORK.has(e.code ?? '') ||
    status === 429 ||
    (status !== undefined && status >= 500)
  );
}

const THROTTLING = new Set([
  'BandwidthLimitExceeded', 'EC2ThrottledException', 'LimitExceededException', 'PriorRequestNotComplete',
  'ProvisionedThroughputExceededException', 'RequestLimitExceeded', 'RequestThrottled', 'RequestThrottledException',
  'SlowDown', 'ThrottledException', 'Throttling', 'ThrottlingException', 'TooManyRequestsException',
  'TransactionInProgressException',
]);
const TRANSIENT = new Set(['TimeoutError', 'RequestTimeout', 'RequestTimeoutException']);
const NETWORK = new Set(['ECONNRESET', 'ECONNREFUSED', 'EPIPE', 'ETIMEDOUT']);

/**
 * The default `retryable` option: a retryable AWS error fails the whole invocation (so the
 * platform retries the batch) instead of becoming a fault, when `STREAM_RETRY_ENABLED=true`.
 */
export function retryable(error: unknown): boolean {
  return process.env['STREAM_RETRY_ENABLED'] === 'true' && isRetryableError(error);
}
