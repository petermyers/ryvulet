import {
  EventBridgeClient,
  PutEventsCommand,
  type PutEventsRequestEntry,
  type PutEventsResultEntry,
} from '@aws-sdk/client-eventbridge';
import { backoff, cachedClient, clientConfig, type ClientOptions } from '@ryvulet/core';

/** Options for {@link EventBridgeConnector}. */
export interface EventBridgeConnectorOptions extends ClientOptions {
  /** Retries for failed entries (default: env `BATCH_MAX_RETRIES` or 8, `BATCH_RETRY_WAIT` or 100 ms). */
  retryConfig?: { maxRetries: number; retryWait: number };
}

/** Events to put. */
export interface PutEventsRequest {
  Entries: PutEventsRequestEntry[];
  /** A global endpoint (needs `@aws-sdk/signature-v4-crt` installed). */
  EndpointId?: string | undefined;
}

/** What putting events returned. */
export interface PutEventsResponse {
  /** The results of the entries that succeeded, over every attempt. */
  Entries: PutEventsResultEntry[];
  attempts: number;
}

/** An EventBridge client. */
export class EventBridgeConnector {
  readonly #client: EventBridgeClient;
  readonly #retry: { maxRetries: number; retryWait: number };

  constructor(options: EventBridgeConnectorOptions = {}) {
    const config = clientConfig('bus', options);
    this.#client = cachedClient('eventbridge', config, () => new EventBridgeClient(config));
    this.#retry = options.retryConfig ?? {
      maxRetries: Number(process.env['BATCH_MAX_RETRIES']) || 8,
      retryWait: Number(process.env['BATCH_RETRY_WAIT']) || 100,
    };
  }

  /** Put events, retrying the entries that failed with backoff. */
  async putEvents(request: PutEventsRequest): Promise<PutEventsResponse> {
    const succeeded: PutEventsResultEntry[] = [];
    let entries = request.Entries;
    for (let attempt = 0; ; attempt++) {
      if (attempt > 0) await backoff(this.#retry.retryWait, attempt);
      const response = await this.#client.send(new PutEventsCommand({ ...request, Entries: entries }));
      const results = response.Entries ?? [];
      succeeded.push(...results.filter((r) => !r.ErrorCode));
      if (!response.FailedEntryCount) return { Entries: succeeded, attempts: attempt + 1 };
      if (attempt >= this.#retry.maxRetries) throw new Error(`Failed batch requests: ${JSON.stringify(response)}`);
      entries = entries.filter((_, i) => results[i]?.ErrorCode);
    }
  }
}
