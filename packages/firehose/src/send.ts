import type { _Record as FirehoseInputRecord } from '@aws-sdk/client-firehose';
import type { Stream } from 'strop';
import {
  adornStandardTags,
  batchWithSize,
  faulty,
  ratelimited,
  serializeEvent,
  storeClaimChecks,
  type ClaimCheck,
  type CompressionOptions,
  type PublishUow,
  type RateOptions,
} from '@ryvulet/core';
import { FirehoseConnector, type FirehoseConnectorOptions, type PutRecordBatchResponse } from './connector.ts';

/** Options for {@link sendToFirehose}. */
export interface SendToFirehoseOptions extends FirehoseConnectorOptions, RateOptions, CompressionOptions {
  /** Records per request, at most 500 (default: env `FIREHOSE_BATCH_SIZE`, `BATCH_SIZE`, else 25). */
  batchSize?: number;
  /** Largest request in bytes, at most 4 MiB (default 4 MiB). */
  maxRequestSize?: number;
  /** Largest record in bytes (default 1000 KiB, the Firehose limit). */
  maxRecordSize?: number;
  /** Concurrent requests (default: env `FIREHOSE_PARALLEL`, `PARALLEL`, else 8). */
  parallel?: number;
  /** Store events too large to send (e.g. `s3ClaimCheck()`) and send a pointer instead. */
  claimCheck?: ClaimCheck;
}

/** What {@link sendToFirehose} adds to each uow. */
export interface FirehoseSent {
  readonly putRecord?: FirehoseInputRecord | undefined;
  readonly putRecordBatchResponse?: PutRecordBatchResponse | undefined;
}

/**
 * Send each uow's `emit` (with the standard tags added) to a delivery stream as a line of
 * JSON, in batches by count and size: e.g. to collect events in a data lake. Uows with
 * nothing to emit pass through. A failed request is a fault for its batch; an event too
 * large to send is a fault for its uow.
 */
export function sendToFirehose(
  options: SendToFirehoseOptions = {},
): <U extends PublishUow>(uows: Stream<U>) => Stream<U & FirehoseSent> {
  const env = process.env;
  const batchSize = Math.min(options.batchSize ?? (Number(env['FIREHOSE_BATCH_SIZE']) || Number(env['BATCH_SIZE']) || 25), 500);
  const maxRequestSize = options.maxRequestSize ?? 4 * 1024 * 1024;
  const maxRecordSize = options.maxRecordSize ?? 1000 * 1024;
  const parallel = options.parallel ?? (Number(env['FIREHOSE_PARALLEL']) || Number(env['PARALLEL']) || 8);
  const connector = new FirehoseConnector(options);

  const toRecord = <U extends PublishUow>(uow: U): U & FirehoseSent => {
    if (!uow.emit || Object.keys(uow.emit).length === 0) return uow;
    const emit = adornStandardTags(uow.emit, uow.pipeline);
    return { ...uow, emit, putRecord: { Data: Buffer.from(`${serializeEvent(emit, options)}\n`) } };
  };
  const sizeOf = (uow: FirehoseSent): number | undefined => uow.putRecord?.Data?.byteLength;

  return <U extends PublishUow>(uows: Stream<U>) =>
    batchWithSize(
      storeClaimChecks(ratelimited(uows, options).map(toRecord), {
        claimCheck: options.claimCheck,
        tooLarge: (uow) => (sizeOf(uow) ?? 0) > Math.min(maxRecordSize, maxRequestSize),
        rebuild: toRecord,
        parallel,
      }),
      sizeOf,
      { batchSize, maxRequestSize, maxEntrySize: maxRecordSize },
    )
      .map((batch) =>
        faulty({ batch }, async (): Promise<Array<U & FirehoseSent>> => {
          const Records = batch.flatMap((uow) => (uow.putRecord ? [uow.putRecord] : []));
          if (Records.length === 0) return batch;
          const putRecordBatchResponse = await connector.putRecordBatch({ Records });
          return batch.map((uow) => ({ ...uow, putRecordBatchResponse }));
        }),
      )
      .parallel(parallel)
      .flatMap((batch) => batch);
}
