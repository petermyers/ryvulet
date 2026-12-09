import type { SendMessageBatchRequestEntry } from '@aws-sdk/client-sqs';
import type { Stream } from 'strop';
import { batchWithSize, faulty, ratelimited, type RateOptions, type Uow } from '@ryvulet/core';
import { SqsConnector, type SendMessageBatchResponse, type SqsConnectorOptions } from './connector.ts';

/** Options for {@link sendToSqs}. */
export interface SendToSqsOptions extends SqsConnectorOptions, RateOptions {
  /** Messages per request, at most 10 (default: env `SQS_BATCH_SIZE`, `BATCH_SIZE`, else 10). */
  batchSize?: number;
  /** Largest request in bytes (default: env `SQS_MAX_PAYLOAD_SIZE`, `MAX_PAYLOAD_SIZE`, else 1 MiB). */
  maxPayloadSize?: number;
  /** Concurrent requests (default: env `SQS_PARALLEL`, `PARALLEL`, else 8). */
  parallel?: number;
}

/** What `sendToSqs` reads from a uow: the message to send, if any. */
export interface SqsMessageUow {
  /** `Id` must be unique within a batch. */
  readonly message?: SendMessageBatchRequestEntry | undefined;
}

/**
 * Send each uow's `message` to a queue, in batches by count and size, adding
 * `sendMessageBatchResponse`. Uows without a message pass through. A failed request is a
 * fault for its batch.
 */
export function sendToSqs(
  options: SendToSqsOptions = {},
): <U extends SqsMessageUow & Partial<Uow>>(uows: Stream<U>) => Stream<U & { sendMessageBatchResponse?: SendMessageBatchResponse }> {
  const env = process.env;
  const batchSize = Math.min(options.batchSize ?? (Number(env['SQS_BATCH_SIZE']) || Number(env['BATCH_SIZE']) || 10), 10);
  const maxRequestSize =
    options.maxPayloadSize ?? (Number(env['SQS_MAX_PAYLOAD_SIZE']) || Number(env['MAX_PAYLOAD_SIZE']) || 1024 * 1024);
  const parallel = options.parallel ?? (Number(env['SQS_PARALLEL']) || Number(env['PARALLEL']) || 8);
  const connector = new SqsConnector(options);

  return (uows) =>
    batchWithSize(
      ratelimited(uows, options),
      (uow) => (uow.message ? Buffer.byteLength(JSON.stringify(uow.message)) : undefined),
      { batchSize, maxRequestSize },
    )
      .map((batch) =>
        faulty({ batch }, async () => {
          const Entries = batch.flatMap((uow) => (uow.message ? [uow.message] : []));
          if (Entries.length === 0) return batch;
          const sendMessageBatchResponse = await connector.sendMessageBatch({ Entries });
          return batch.map((uow) => ({ ...uow, sendMessageBatchResponse }));
        }),
      )
      .parallel(parallel)
      .flatMap((batch) => batch);
}
