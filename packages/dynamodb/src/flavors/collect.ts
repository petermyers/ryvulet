import type { Stream } from 'strop';
import {
  faultyStep,
  onEvents,
  parallelOf,
  toRule,
  type BaseRule,
  type EventEnvelope,
  type EventMap,
  type EventTypeMatcher,
  type Matched,
  type Rule,
  type Uow,
} from '@ryvulet/core';
import type { PutRequest } from '../requests.ts';
import { putDynamoDB, type DynamoDBSinkOptions } from '../sinks.ts';
import { ttlOf, type TtlOption } from '../ttl.ts';
import type { CollectedItem } from './collected.ts';

type In<M extends EventMap, ET> = Uow<Matched<M, ET>>;
type Keyed<M extends EventMap, ET> = In<M, ET> & { readonly key: string | undefined };

/** A {@link collect} rule. */
export interface CollectRule<M extends EventMap, ET extends EventTypeMatcher<M>> extends BaseRule<M, ET>, Omit<DynamoDBSinkOptions, 'parallel'> {
  /** The key to correlate events on (default: the event's partitionKey). */
  correlationKey?: (uow: In<M, ET>) => string | undefined;
  /** Days to keep the event, or its TTL (default: env `TTL`, else 33 days). */
  ttl?: TtlOption<In<M, ET>>;
  /** Emit an `expired` event when the TTL passes: `true` for `<type>-expired`, or the type to emit. */
  expire?: boolean | string;
  /** Keep the event's `raw` (default false). */
  includeRaw?: boolean;
  /** Store something other than the default item. */
  toPutRequest?: (uow: Keyed<M, ET>) => PutRequest;
}

/**
 * Collect events in a micro event store (a DynamoDB table, single-table design), keyed by
 * event id so a redelivered event is stored once, and indexed by a correlation key.
 */
export function collect<M extends EventMap>(): <const ET extends EventTypeMatcher<M>>(rule: CollectRule<M, ET>) => Rule {
  return <const ET extends EventTypeMatcher<M>>(rule: CollectRule<M, ET>) => {
    const parallel = parallelOf(rule);
    const put = putDynamoDB(rule);
    return toRule('collect', rule, (uows: Stream<Uow<EventEnvelope>>) =>
      faultyStep(onEvents(uows, rule), parallel, (u) => {
        const keyed = { ...u, key: rule.correlationKey ? rule.correlationKey(u) : u.event.partitionKey };
        return { ...keyed, putRequest: rule.toPutRequest ? rule.toPutRequest(keyed) : toItem(keyed) };
      }).through(put),
    );

    function toItem(u: Keyed<M, ET>): PutRequest {
      const { raw, ...event } = u.event as EventEnvelope;
      const item: CollectedItem = {
        pk: u.event.id,
        sk: 'EVENT',
        discriminator: 'EVENT',
        timestamp: u.event.timestamp,
        awsregion: process.env['AWS_REGION'],
        sequenceNumber: sequenceNumberOf(u.record),
        ttl: ttlOf(rule.ttl, u),
        expire: rule.expire,
        data: u.key,
        event: rule.includeRaw && raw ? { ...event, raw } : event,
      };
      return { Item: item };
    }
  };
}

/** The record's sequence number, for Kinesis and SQS FIFO records. */
export function sequenceNumberOf(record: unknown): string | undefined {
  const r = record as { kinesis?: { sequenceNumber?: string }; attributes?: { SequenceNumber?: string } } | undefined;
  return r?.kinesis?.sequenceNumber ?? r?.attributes?.SequenceNumber;
}
