import type { PutRecordsRequestEntry } from '@aws-sdk/client-kinesis';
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
import { KinesisConnector, type KinesisConnectorOptions, type PutRecordsResponse } from './connector.ts';

/** Options for {@link publishToKinesis}. */
export interface PublishToKinesisOptions extends KinesisConnectorOptions, RateOptions, CompressionOptions {
  /** Records per request, at most 500 (default: env `PUBLISH_BATCH_SIZE`, `BATCH_SIZE`, else 25). */
  batchSize?: number;
  /** Largest request in bytes, at most 5 MiB (default: env `PUBLISH_MAX_REQ_SIZE`, else 5 MiB). */
  maxRequestSize?: number;
  /** Largest record in bytes (default 1 MiB, the Kinesis limit). */
  maxRecordSize?: number;
  /** Concurrent requests (default: env `PUBLISH_PARALLEL`, `PARALLEL`, else 8). */
  parallel?: number;
  /** Store events too large to publish (e.g. `s3ClaimCheck()`) and publish a pointer instead. */
  claimCheck?: ClaimCheck;
}

/** What `publishToKinesis` adds to each uow. */
export interface KinesisPublished {
  readonly publishRequestEntry?: PutRecordsRequestEntry | undefined;
  readonly publishResponse?: PutRecordsResponse | undefined;
}

/**
 * Publish each uow's `emit` (with the standard tags added) to a Kinesis stream, keyed by
 * its `partitionKey` (else its `id`), in batches by count and size. Uows with nothing to emit
 * pass through. A failed request is a fault for its batch; an event too large to publish is
 * a fault for its uow.
 */
export function publishToKinesis(
  options: PublishToKinesisOptions = {},
): <U extends PublishUow>(uows: Stream<U>) => Stream<U & KinesisPublished> {
  const env = process.env;
  const batchSize = Math.min(options.batchSize ?? (Number(env['PUBLISH_BATCH_SIZE']) || Number(env['BATCH_SIZE']) || 25), 500);
  const maxRequestSize = options.maxRequestSize ?? (Number(env['PUBLISH_MAX_REQ_SIZE']) || 5 * 1024 * 1024);
  const maxRecordSize = options.maxRecordSize ?? 1024 * 1024;
  const parallel = options.parallel ?? (Number(env['PUBLISH_PARALLEL']) || Number(env['PARALLEL']) || 8);
  const connector = new KinesisConnector(options);

  const toEntry = <U extends PublishUow>(uow: U): U & KinesisPublished => {
    if (!uow.emit || Object.keys(uow.emit).length === 0) return uow;
    const emit = adornStandardTags(uow.emit, uow.pipeline);
    return {
      ...uow,
      emit,
      publishRequestEntry: { Data: Buffer.from(serializeEvent(emit, options)), PartitionKey: emit.partitionKey ?? emit.id },
    };
  };
  // The size Kinesis counts: the data and the partition key (toEntry always sets both).
  const sizeOf = (entry: PutRecordsRequestEntry): number => entry.Data!.byteLength + Buffer.byteLength(entry.PartitionKey!);

  return <U extends PublishUow>(uows: Stream<U>) =>
    batchWithSize(
      storeClaimChecks(ratelimited(uows, options).map(toEntry), {
        claimCheck: options.claimCheck,
        tooLarge: (uow) => (uow.publishRequestEntry ? sizeOf(uow.publishRequestEntry) : 0) > Math.min(maxRecordSize, maxRequestSize),
        rebuild: toEntry,
        parallel,
      }),
      (uow) => (uow.publishRequestEntry ? sizeOf(uow.publishRequestEntry) : undefined),
      { batchSize, maxRequestSize, maxEntrySize: maxRecordSize },
    )
      .map((batch) =>
        faulty({ batch }, async (): Promise<Array<U & KinesisPublished>> => {
          const Records = batch.flatMap((uow) => (uow.publishRequestEntry ? [uow.publishRequestEntry] : []));
          if (Records.length === 0) return batch;
          const publishResponse = await connector.putRecords({ Records });
          return batch.map((uow) => ({ ...uow, publishResponse }));
        }),
      )
      .parallel(parallel)
      .flatMap((batch) => batch);
}
