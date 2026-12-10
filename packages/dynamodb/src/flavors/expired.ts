import type { Stream } from 'strop';
import { faultyStep, parallelOf, publisherFor, type EventEnvelope, type Publisher, type Rule, type Uow } from '@ryvulet/core';
import type { DynamoDBStreamRecord } from '../records.ts';
import type { CollectedItem } from './collected.ts';

/** Options for {@link expired}. */
export interface ExpiredOptions {
  /** Default `expired`. */
  id?: string;
  /** Publishes the expired events (default: the one set with `setDefaultPublish`). */
  publish?: Publisher;
  parallel?: number;
}

/**
 * Emit an expired event when DynamoDB's TTL removes an item that `collect` or `correlate`
 * stored with `expire` set: `<type>-expired` (`<type>.expired` for dotted types), or the
 * type `expire` names. Its timestamp is the TTL. TTL deletion is not prompt, so use this for
 * event-time logic, not processing-time logic.
 */
export function expired(options: ExpiredOptions = {}): Rule {
  const parallel = parallelOf(options);
  return {
    id: options.id ?? 'expired',
    flavor: 'expired',
    handles: () => true,
    pipeline: (uows: Stream<Uow<EventEnvelope>>) => {
      const emitted = faultyStep(uows.filter(forExpiration), parallel, (uow) => {
        const { ttl, expire, event } = uow.event.raw?.old as CollectedItem;
        const emit: EventEnvelope = {
          ...event,
          id: uow.event.id,
          type: typeof expire === 'string' ? expire : event.type.includes('.') ? `${event.type}.expired` : `${event.type}-expired`,
          timestamp: ttl * 1000 + (event.timestamp % 1000),
          triggers: [{ id: event.id, type: event.type, timestamp: event.timestamp }],
        };
        return { ...uow, emit };
      });
      return publisherFor(options.publish, `expired rule ${options.id ?? 'expired'}`)(emitted);
    },
  };
}

function forExpiration(uow: Uow<EventEnvelope>): boolean {
  const { raw } = uow.event;
  const old = raw?.old as Partial<CollectedItem> | undefined;
  if (raw?.new || !old?.event || old.ttl === undefined || old.expire === undefined || old.expire === false) return false;
  const removed = (uow.record as Partial<DynamoDBStreamRecord> | undefined)?.dynamodb?.ApproximateCreationDateTime;
  return removed === undefined || removed >= old.ttl; // removed by the TTL, not deleted early
}
