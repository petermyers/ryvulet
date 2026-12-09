import type { Stream } from 'strop';
import { ratelimited, type RateOptions } from './ratelimit.ts';
import { requestStep } from './steps.ts';
import type { FaultUow } from './uow.ts';

/** An HTTP request for {@link fetchHttp}: `fetch`'s options, plus the URL and how to read the response. */
export interface FetchRequest extends RequestInit {
  url: string | URL;
  /** How to read the body (default `json`). */
  responseType?: 'json' | 'text' | 'arrayBuffer' | 'blob';
}

/** Options for {@link fetchHttp}. */
export interface FetchOptions extends RateOptions {
  /** Request timeout in ms (default: env `FETCH_TIMEOUT`, `TIMEOUT`, else 1000). */
  timeout?: number;
  /** Concurrent requests (default: env `FETCH_PARALLEL`, `PARALLEL`, else 8). */
  parallel?: number;
}

/** An HTTP response that isn't 2xx. Its `status` says whether it's worth retrying (see `isRetryableError`). */
export class HttpError extends Error {
  override name = 'HttpError';
  readonly status: number;
  constructor(response: Response) {
    super(`HTTP Error Response: ${response.status} ${response.statusText}`);
    this.status = response.status;
  }
}

/**
 * Send each uow's `fetchRequest` with the platform's `fetch` (uows without one pass through),
 * adding the body as `fetchResponse`. A non-2xx response is an {@link HttpError}, and that and
 * any other failure is a fault for the uow. A 204 gives `undefined`.
 * (aws-lambda-stream's `fetch`; renamed so it doesn't shadow the global.)
 */
export function fetchHttp(
  options: FetchOptions = {},
): <U extends { readonly fetchRequest?: FetchRequest | undefined } & FaultUow>(uows: Stream<U>) => Stream<U & { readonly fetchResponse?: unknown }> {
  const env = process.env;
  const timeout = options.timeout ?? (Number(env['FETCH_TIMEOUT']) || Number(env['TIMEOUT']) || 1000);
  const parallel = options.parallel ?? (Number(env['FETCH_PARALLEL']) || Number(env['PARALLEL']) || 8);
  const send = async ({ url, responseType = 'json', ...init }: FetchRequest): Promise<unknown> => {
    const response = await fetch(url, { signal: AbortSignal.timeout(timeout), ...init });
    if (!response.ok) throw new HttpError(response);
    return response.status === 204 ? undefined : response[responseType]();
  };
  const step = requestStep('fetchRequest', 'fetchResponse', send, parallel);
  return (uows) => step(ratelimited(uows, options));
}
