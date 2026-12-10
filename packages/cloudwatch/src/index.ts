import {
  CloudWatchClient,
  PutMetricDataCommand,
  type PutMetricDataCommandInput,
  type PutMetricDataCommandOutput,
} from '@aws-sdk/client-cloudwatch';
import type { Stream } from 'strop';
import { cachedClient, clientConfig, requestStep, type ClientOptions, type FaultUow } from '@ryvulet/core';

/** Metrics to put: a namespace and its data. */
export type PutMetricDataRequest = PutMetricDataCommandInput;

/** A CloudWatch client. Its timeout defaults to env `CW_TIMEOUT`, `TIMEOUT`, else 1000 ms. */
export class CloudWatchConnector {
  readonly #client: CloudWatchClient;

  constructor(options: ClientOptions = {}) {
    const config = clientConfig('cw', options);
    this.#client = cachedClient('cw', config, () => new CloudWatchClient(config));
  }

  /** Put metric data. */
  putMetricData(request: PutMetricDataRequest): Promise<PutMetricDataCommandOutput> {
    return this.#client.send(new PutMetricDataCommand(request));
  }
}

/** Options for {@link putMetrics}. */
export interface PutMetricsOptions extends ClientOptions {
  /** Concurrent requests (default: env `CW_PARALLEL`, `PARALLEL`, else 8). */
  parallel?: number;
}

/**
 * Put each uow's `putMetricDataRequest` (uows without one pass through), adding
 * `putMetricDataResponse`. (Upstream's `putRequest`, which is also the S3 put's field.)
 */
export function putMetrics(
  options: PutMetricsOptions = {},
): <U extends { readonly putMetricDataRequest?: PutMetricDataRequest | undefined } & FaultUow>(
  uows: Stream<U>,
) => Stream<U & { readonly putMetricDataResponse?: PutMetricDataCommandOutput }> {
  const connector = new CloudWatchConnector(options);
  const parallel = options.parallel ?? (Number(process.env['CW_PARALLEL']) || Number(process.env['PARALLEL']) || 8);
  return requestStep('putMetricDataRequest', 'putMetricDataResponse', (r: PutMetricDataRequest) => connector.putMetricData(r), parallel);
}
