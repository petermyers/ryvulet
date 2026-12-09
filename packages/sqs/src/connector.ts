import {
  SQSClient,
  SendMessageBatchCommand,
  type SendMessageBatchRequestEntry,
  type SendMessageBatchResultEntry,
} from '@aws-sdk/client-sqs';
import { backoff, cachedClient, clientConfig, type ClientOptions } from '@ryvulet/core';

/** Options for {@link SqsConnector}. */
export interface SqsConnectorOptions extends ClientOptions {
  /** Default: env `QUEUE_URL`. */
  queueUrl?: string;
  /** Retries for failed messages (default: env `BATCH_MAX_RETRIES` or 8, `BATCH_RETRY_WAIT` or 100 ms). */
  retryConfig?: { maxRetries: number; retryWait: number };
}

/** Messages to send. */
export interface SendMessageBatchRequest {
  /** Default: the connector's queue. */
  QueueUrl?: string | undefined;
  Entries: SendMessageBatchRequestEntry[];
}

/** What sending messages returned. */
export interface SendMessageBatchResponse {
  /** The messages sent, over every attempt. */
  Successful: SendMessageBatchResultEntry[];
  attempts: number;
}

/** An SQS client for one queue. */
export class SqsConnector {
  readonly #queueUrl: string | undefined;
  readonly #client: SQSClient;
  readonly #retry: { maxRetries: number; retryWait: number };

  constructor(options: SqsConnectorOptions = {}) {
    this.#queueUrl = options.queueUrl;
    const config = clientConfig('sqs', options);
    this.#client = cachedClient('sqs', config, () => new SQSClient(config));
    this.#retry = options.retryConfig ?? {
      maxRetries: Number(process.env['BATCH_MAX_RETRIES']) || 8,
      retryWait: Number(process.env['BATCH_RETRY_WAIT']) || 100,
    };
  }

  /** The default queue (default: env `QUEUE_URL`, read at each request). */
  get queueUrl(): string | undefined {
    return this.#queueUrl ?? process.env['QUEUE_URL'];
  }

  /** Send messages, retrying the ones that failed with backoff. */
  async sendMessageBatch(request: SendMessageBatchRequest): Promise<SendMessageBatchResponse> {
    const QueueUrl = request.QueueUrl ?? this.queueUrl;
    const successful: SendMessageBatchResultEntry[] = [];
    let entries = request.Entries;
    for (let attempt = 0; ; attempt++) {
      if (attempt > 0) await backoff(this.#retry.retryWait, attempt);
      const response = await this.#client.send(new SendMessageBatchCommand({ QueueUrl, Entries: entries }));
      successful.push(...(response.Successful ?? []));
      const failed = new Set((response.Failed ?? []).map((f) => f.Id));
      if (failed.size === 0) return { Successful: successful, attempts: attempt + 1 };
      if (attempt >= this.#retry.maxRetries) throw new Error(`Failed batch requests: ${JSON.stringify(response)}`);
      entries = entries.filter((e) => failed.has(e.Id));
    }
  }
}
