import type { EventEnvelope } from '../events.ts';
import { Fault } from '../faults.ts';
import type { SourceUow } from '../uow.ts';
import { decompress } from '../util/compression.ts';

/** Parse an event's JSON (undoing `compress`), checking it looks like an event. */
export function parseEvent(json: string): Omit<EventEnvelope, 'id'> & { id?: string } {
  const event: unknown = JSON.parse(json, decompress);
  if (typeof event !== 'object' || event === null || typeof (event as { type?: unknown }).type !== 'string') {
    throw new TypeError('Not an event: expected a JSON object with a string "type"');
  }
  return event as EventEnvelope;
}

/** The uow for `record`, or a {@link Fault} for the record if `toEvent` fails. */
export function decode<R>(record: R, toEvent: () => EventEnvelope): SourceUow<EventEnvelope, R> {
  try {
    return { record, event: toEvent() };
  } catch (error) {
    throw new Fault(error, { record });
  }
}

/**
 * Drop events tagged `skip` (integration tests record their own events with it, see
 * {@link skipTag}).
 */
export function outSkip(uow: SourceUow): boolean {
  const skip = uow.event.tags?.['skip'];
  return skip === undefined || skip === 'false' || (skip as unknown) === false;
}

/** Tags for events published by integration tests: `skip` when `NODE_ENV=test`. */
export function skipTag(): { skip?: 'true' } {
  return process.env['NODE_ENV'] === 'test' ? { skip: 'true' } : {};
}
