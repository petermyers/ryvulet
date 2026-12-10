import {
  FirehoseClient,
  PutRecordBatchCommand,
  type PutRecordBatchResponseEntry,
  type _Record as FirehoseInputRecord,
} from '@aws-sdk/client-firehose';
import { backoff, cachedClient, clientConfig, type ClientOptions } from '@ryvulet/core';

/** Options for {@link FirehoseConnector}. */
export interface FirehoseConnectorOptions extends ClientOptions {
  /** Default: env `DELIVERY_STREAM_NAME`, read at each request. */
  deliveryStreamName?: string;
  /** Retries for failed records (default: env `BATCH_MAX_RETRIES` or 8, `BATCH_RETRY_WAIT` or 100 ms). */
  retryConfig?: { maxRetries: number; retryWait: number };
}

/** Records to put. */
export interface PutRecordBatchRequest {
  /** Default: the connector's delivery stream. */
  DeliveryStreamName?: string | undefined;
  Records: FirehoseInputRecord[];
}

/** What putting records returned. */
export interface PutRecordBatchResponse {
  /** The results of the records that succeeded, over every attempt. */
  RequestResponses: PutRecordBatchResponseEntry[];
  attempts: number;
}

/** A Firehose client for one delivery stream. */
export class FirehoseConnector {
  readonly #deliveryStreamName: string | undefined;
  readonly #client: FirehoseClient;
  readonly #retry: { maxRetries: number; retryWait: number };

  constructor(options: FirehoseConnectorOptions = {}) {
    this.#deliveryStreamName = options.deliveryStreamName;
    const config = clientConfig('firehose', options);
    this.#client = cachedClient('firehose', config, () => new FirehoseClient(config));
    this.#retry = options.retryConfig ?? {
      maxRetries: Number(process.env['BATCH_MAX_RETRIES']) || 8,
      retryWait: Number(process.env['BATCH_RETRY_WAIT']) || 100,
    };
  }

  /** The default delivery stream. */
  get deliveryStreamName(): string | undefined {
    return this.#deliveryStreamName ?? process.env['DELIVERY_STREAM_NAME'];
  }

  /** Put records, retrying the ones that failed with backoff. */
  async putRecordBatch(request: PutRecordBatchRequest): Promise<PutRecordBatchResponse> {
    const DeliveryStreamName = request.DeliveryStreamName ?? this.deliveryStreamName;
    const succeeded: PutRecordBatchResponseEntry[] = [];
    let records = request.Records;
    for (let attempt = 0; ; attempt++) {
      if (attempt > 0) await backoff(this.#retry.retryWait, attempt);
      const response = await this.#client.send(new PutRecordBatchCommand({ DeliveryStreamName, Records: records }));
      const results = response.RequestResponses ?? [];
      succeeded.push(...results.filter((r) => !r.ErrorCode));
      if (!response.FailedPutCount) return { RequestResponses: succeeded, attempts: attempt + 1 };
      if (attempt >= this.#retry.maxRetries) throw new Error(`Failed batch requests: ${JSON.stringify(response)}`);
      records = records.filter((_, i) => results[i]?.ErrorCode);
    }
  }
}
