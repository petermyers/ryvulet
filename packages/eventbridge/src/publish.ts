import type { PutEventsRequestEntry } from '@aws-sdk/client-eventbridge';
import type { Stream } from 'strop';
import {
  FAULT_COMPRESSION_IGNORE,
  FAULT_EVENT_TYPE,
  adornStandardTags,
  batchWithSize,
  compress,
  faulty,
  ratelimited,
  type CompressionOptions,
  type PublishUow,
  type RateOptions,
} from '@ryvulet/core';
import { EventBridgeConnector, type EventBridgeConnectorOptions, type PutEventsResponse } from './connector.ts';

export interface PublishToEventBridgeOptions extends EventBridgeConnectorOptions, RateOptions, CompressionOptions {
  /** Default: env `BUS_NAME`. */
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
}

/** What `publishToEventBridge` adds to each uow. */
export interface EventBridgePublished {
  readonly publishRequestEntry?: PutEventsRequestEntry | undefined;
  readonly publishResponse?: PutEventsResponse | undefined;
}

/**
 * Publish each uow's `event` (with the standard tags added) to an event bus, in batches by
 * count and size. Uows without an event pass through. A failed request is a fault for its
 * batch; an event too large to publish is a fault for its uow.
 */
export function publishToEventBridge(
  options: PublishToEventBridgeOptions = {},
): <U extends PublishUow>(uows: Stream<U>) => Stream<U & EventBridgePublished> {
  const env = process.env;
  const busName = options.busName ?? env['BUS_NAME'];
  const source = options.source ?? env['BUS_SRC'] ?? 'custom';
  const endpointId = options.endpointId ?? env['BUS_ENDPOINT_ID'];
  const batchSize = Math.min(options.batchSize ?? (Number(env['PUBLISH_BATCH_SIZE']) || Number(env['BATCH_SIZE']) || 10), 10);
  const maxRequestSize =
    options.maxRequestSize ?? (Number(env['PUBLISH_MAX_REQ_SIZE']) || Number(env['MAX_REQ_SIZE']) || 256 * 1024);
  const parallel = options.parallel ?? (Number(env['PUBLISH_PARALLEL']) || Number(env['PARALLEL']) || 8);
  const connector = new EventBridgeConnector(options);
  const compression = (type: string): CompressionOptions =>
    type === FAULT_EVENT_TYPE ? { ...options, compressionIgnore: FAULT_COMPRESSION_IGNORE } : options;

  const toEntry = <U extends PublishUow>(uow: U): U & EventBridgePublished => {
    if (!uow.event || Object.keys(uow.event).length === 0) return uow;
    const event = adornStandardTags(uow.event, uow.pipeline);
    return {
      ...uow,
      event,
      publishRequestEntry: {
        EventBusName: busName,
        Source: source,
        DetailType: event.type,
        Detail: JSON.stringify(event, compress(compression(event.type))),
      },
    };
  };

  return <U extends PublishUow>(uows: Stream<U>) =>
    batchWithSize(
      ratelimited(uows, options).map(toEntry),
      (uow) => (uow.publishRequestEntry ? Buffer.byteLength(JSON.stringify(uow.publishRequestEntry)) : undefined),
      { batchSize, maxRequestSize },
    )
      .map((batch) =>
        faulty({ batch }, async (): Promise<Array<U & EventBridgePublished>> => {
          const Entries = batch.flatMap((uow) => (uow.publishRequestEntry ? [uow.publishRequestEntry] : []));
          if (Entries.length === 0) return batch;
          const publishResponse = await connector.putEvents({ Entries, ...(endpointId ? { EndpointId: endpointId } : {}) });
          return batch.map((uow) => ({ ...uow, publishResponse }));
        }),
      )
      .parallel(parallel)
      .flatMap((batch) => batch);
}
