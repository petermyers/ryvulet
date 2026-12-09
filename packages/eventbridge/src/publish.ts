import type { PutEventsRequestEntry } from '@aws-sdk/client-eventbridge';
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
import { EventBridgeConnector, type EventBridgeConnectorOptions, type PutEventsResponse } from './connector.ts';

/** Options for {@link publishToEventBridge}. */
export interface PublishToEventBridgeOptions extends EventBridgeConnectorOptions, RateOptions, CompressionOptions {
  /** Default: env `BUS_NAME` (read at each request, like the other names below). */
  busName?: string;
  /** The events' `Source` (default: env `BUS_SRC`, else `custom`). */
  source?: string;
  /** A global endpoint (default: env `BUS_ENDPOINT_ID`); needs `@aws-sdk/signature-v4-crt` installed. */
  endpointId?: string;
  /** Entries per request, at most 10 (default: env `PUBLISH_BATCH_SIZE`, `BATCH_SIZE`, else 10). */
  batchSize?: number;
  /** Largest request in bytes (default: env `PUBLISH_MAX_REQ_SIZE`, `MAX_REQ_SIZE`, else 256 KiB). */
  maxRequestSize?: number;
  /** Concurrent requests (default: env `PUBLISH_PARALLEL`, `PARALLEL`, else 8). */
  parallel?: number;
  /** Store events too large to publish (e.g. `s3ClaimCheck()`) and publish a pointer instead. */
  claimCheck?: ClaimCheck;
}

/** What `publishToEventBridge` adds to each uow. */
export interface EventBridgePublished {
  readonly publishRequestEntry?: PutEventsRequestEntry | undefined;
  readonly publishResponse?: PutEventsResponse | undefined;
}

/**
 * Publish each uow's `emit` (with the standard tags added) to an event bus, in batches by
 * count and size. Uows with nothing to emit pass through. A failed request is a fault for its
 * batch; an event too large to publish is a fault for its uow.
 */
export function publishToEventBridge(
  options: PublishToEventBridgeOptions = {},
): <U extends PublishUow>(uows: Stream<U>) => Stream<U & EventBridgePublished> {
  const env = process.env;
  const batchSize = Math.min(options.batchSize ?? (Number(env['PUBLISH_BATCH_SIZE']) || Number(env['BATCH_SIZE']) || 10), 10);
  const maxRequestSize =
    options.maxRequestSize ?? (Number(env['PUBLISH_MAX_REQ_SIZE']) || Number(env['MAX_REQ_SIZE']) || 256 * 1024);
  const parallel = options.parallel ?? (Number(env['PUBLISH_PARALLEL']) || Number(env['PARALLEL']) || 8);
  const connector = new EventBridgeConnector(options);

  const toEntry = <U extends PublishUow>(uow: U): U & EventBridgePublished => {
    if (!uow.emit || Object.keys(uow.emit).length === 0) return uow;
    const emit = adornStandardTags(uow.emit, uow.pipeline);
    return {
      ...uow,
      emit,
      publishRequestEntry: {
        EventBusName: options.busName ?? process.env['BUS_NAME'],
        Source: options.source ?? process.env['BUS_SRC'] ?? 'custom',
        DetailType: emit.type,
        Detail: serializeEvent(emit, options),
      },
    };
  };

  const entrySize = (uow: EventBridgePublished): number | undefined =>
    uow.publishRequestEntry ? Buffer.byteLength(JSON.stringify(uow.publishRequestEntry)) : undefined;

  return <U extends PublishUow>(uows: Stream<U>) =>
    batchWithSize(
      storeClaimChecks(ratelimited(uows, options).map(toEntry), {
        claimCheck: options.claimCheck,
        tooLarge: (uow) => (entrySize(uow) ?? 0) > maxRequestSize,
        rebuild: toEntry,
        parallel,
      }),
      entrySize,
      { batchSize, maxRequestSize },
    )
      .map((batch) =>
        faulty({ batch }, async (): Promise<Array<U & EventBridgePublished>> => {
          const Entries = batch.flatMap((uow) => (uow.publishRequestEntry ? [uow.publishRequestEntry] : []));
          if (Entries.length === 0) return batch;
          const endpointId = options.endpointId ?? process.env['BUS_ENDPOINT_ID'];
          const publishResponse = await connector.putEvents({ Entries, ...(endpointId ? { EndpointId: endpointId } : {}) });
          return batch.map((uow) => ({ ...uow, publishResponse }));
        }),
      )
      .parallel(parallel)
      .flatMap((batch) => batch);
}
