import {
  KinesisClient,
  PutRecordsCommand,
  type PutRecordsRequestEntry,
  type PutRecordsResultEntry,
} from '@aws-sdk/client-kinesis';
import { backoff, cachedClient, clientConfig, type ClientOptions } from '@ryvulet/core';

/** Options for {@link KinesisConnector}. */
export interface KinesisConnectorOptions extends ClientOptions {
  /** Default: env `STREAM_NAME`. */
  streamName?: string;
  /** Retries for failed records (default: env `BATCH_MAX_RETRIES` or 8, `BATCH_RETRY_WAIT` or 100 ms). */
  retryConfig?: { maxRetries: number; retryWait: number };
}

/** Records to put. */
export interface PutRecordsRequest {
  /** Default: the connector's stream. */
  StreamName?: string | undefined;
  Records: PutRecordsRequestEntry[];
}

/** What putting records returned. */
export interface PutRecordsResponse {
  /** The results of the records that succeeded, over every attempt. */
  Records: PutRecordsResultEntry[];
  attempts: number;
}

/** A Kinesis client for one stream. */
export class KinesisConnector {
  readonly #streamName: string | undefined;
  readonly #client: KinesisClient;
  readonly #retry: { maxRetries: number; retryWait: number };

  constructor(options: KinesisConnectorOptions = {}) {
    this.#streamName = options.streamName;
    const config = clientConfig('kinesis', options);
    this.#client = cachedClient('kinesis', config, () => new KinesisClient(config));
    this.#retry = options.retryConfig ?? {
      maxRetries: Number(process.env['BATCH_MAX_RETRIES']) || 8,
      retryWait: Number(process.env['BATCH_RETRY_WAIT']) || 100,
    };
  }

  /** The default stream (default: env `STREAM_NAME`, read at each request). */
  get streamName(): string | undefined {
    return this.#streamName ?? process.env['STREAM_NAME'];
  }

  /** Put records, retrying the ones that failed with backoff. */
  async putRecords(request: PutRecordsRequest): Promise<PutRecordsResponse> {
    const StreamName = request.StreamName ?? this.streamName;
    const succeeded: PutRecordsResultEntry[] = [];
    let records = request.Records;
    for (let attempt = 0; ; attempt++) {
      if (attempt > 0) await backoff(this.#retry.retryWait, attempt);
      const response = await this.#client.send(new PutRecordsCommand({ StreamName, Records: records }));
      const results = response.Records ?? [];
      succeeded.push(...results.filter((r) => !r.ErrorCode));
      if (!response.FailedRecordCount) return { Records: succeeded, attempts: attempt + 1 };
      if (attempt >= this.#retry.maxRetries) throw new Error(`Failed batch requests: ${JSON.stringify(response)}`);
      records = records.filter((_, i) => results[i]?.ErrorCode);
    }
  }
}
