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
import { putDynamoDB, type DynamoDBSinkOptions } from '../sinks.ts';
import { ttlOf, type TtlOption } from '../ttl.ts';
import { ALL_TYPES, insertedItem, normalize, type CollectedMeta, type CorrelationItem } from './collected.ts';

type In<M extends EventMap, ET> = Uow<Matched<M, ET>> & { readonly meta: CollectedMeta };

/** A {@link correlate} rule. */
export interface CorrelateRule<M extends EventMap, ET extends EventTypeMatcher<M>>
  extends Omit<BaseRule<M, ET>, 'filters'>,
    Omit<DynamoDBSinkOptions, 'parallel'> {
  filters?: ReadonlyArray<(uow: In<M, ET>) => boolean>;
  /** The key to correlate the event under. */
  correlationKey: (uow: In<M, ET>) => string;
  /** For a second set of correlations on the same key (stored as `<key>.<suffix>`). */
  correlationKeySuffix?: string;
  /** Days to keep the correlation, or its TTL (default: the collected event's). */
  ttl?: TtlOption<In<M, ET>>;
  /** Emit an `expired` event when the TTL passes: `true` for `<type>-expired`, or the type to emit. */
  expire?: boolean | string;
}

/**
 * Store collected events again under another correlation key, for `evaluate` to query.
 * Runs in the trigger function on the micro event store's stream.
 */
export function correlate<M extends EventMap>(): <const ET extends EventTypeMatcher<M>>(rule: CorrelateRule<M, ET>) => Rule {
  return <const ET extends EventTypeMatcher<M>>(rule: CorrelateRule<M, ET>) => {
    const parallel = parallelOf(rule);
    const put = putDynamoDB(rule);
    return toRule('correlate', rule, (uows: Stream<Uow<EventEnvelope>>) => {
      const collected = uows.flatMap((uow) => {
        const item = insertedItem(uow.event, false);
        return item ? [normalize(uow, item)] : [];
      });
      const events = onEvents(collected, { ...rule, filters: [] }) as Stream<In<M, ET>>;
      const filters = rule.filters ?? [];
      return faultyStep(
        events.filter((u) => filters.every((f) => f(u))),
        parallel,
        (u) => {
          const key = rule.correlationKey(u);
          const pk = rule.correlationKeySuffix ? `${key}.${rule.correlationKeySuffix}` : key;
          const item: CorrelationItem = {
            pk,
            sk: u.event.id,
            discriminator: 'CORREL',
            timestamp: u.event.timestamp,
            awsregion: process.env['AWS_REGION'],
            sequenceNumber: u.meta.sequenceNumber,
            ttl: rule.ttl === undefined && u.meta.ttl !== undefined ? u.meta.ttl : ttlOf(rule.ttl, u),
            expire: rule.expire,
            suffix: rule.correlationKeySuffix,
            ruleId: rule.id,
            event: u.event,
          };
          return { ...u, key: pk, putRequest: { Item: item } };
        },
      ).through(put);
    }, ALL_TYPES);
  };
}
