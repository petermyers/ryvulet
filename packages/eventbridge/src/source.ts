import { randomUUID } from 'node:crypto';
import { strop, type Stream } from 'strop';
import type { EventBridgeEvent } from './records.ts';
import type { EventEnvelope } from '@ryvulet/core';
import type { SourceUow } from '@ryvulet/core';
import { decode } from '@ryvulet/core';

/** A single uow for an EventBridge invocation: the event is the `detail`. */
export function fromEventBridge(event: EventBridgeEvent): Stream<SourceUow<EventEnvelope, EventBridgeEvent>> {
  return strop([event]).map((record) =>
    decode(record, () => {
      const detail = record.detail as Partial<EventEnvelope>;
      if (typeof detail?.type !== 'string') throw new TypeError('Not an event: the detail has no string "type"');
      return { ...detail, id: detail.id ?? record.id } as EventEnvelope;
    }),
  );
}

/** Test helper: the EventBridge Lambda event for `event`. */
export function toEventBridgeRecord(event: { type: string } & Record<string, unknown>): EventBridgeEvent {
  return {
    'version': '0',
    'id': '0',
    'source': 'test',
    'region': process.env['AWS_REGION'] ?? 'us-west-2',
    'detail-type': event.type,
    'detail': event,
  };
}

/** The input of a scheduled rule (or EventBridge Scheduler schedule) that invokes a function. */
export interface CronEvent {
  /** The event type to give it (default `cron`): set it in the schedule's input. */
  type?: string;
  id?: string;
  /** EventBridge's scheduled events carry `time`, an ISO date. */
  time?: string;
  timestamp?: number;
  [key: string]: unknown;
}

/**
 * The single uow for a scheduled invocation: the schedule's input as the event. It is
 * usually a custom input with a `type`, e.g. `{ "type": "nightly-report" }`; without one
 * the type is `cron`. The id defaults to a new UUID and the timestamp to `time`, else now.
 */
export function fromCron(event: CronEvent): Stream<SourceUow<EventEnvelope, CronEvent>> {
  const timestamp = event.timestamp ?? (event.time === undefined ? Number.NaN : Date.parse(event.time));
  return strop([
    {
      record: event,
      event: {
        ...event,
        id: event.id ?? randomUUID(),
        type: event.type ?? 'cron',
        timestamp: Number.isNaN(timestamp) ? Date.now() : timestamp,
      },
    },
  ]);
}
