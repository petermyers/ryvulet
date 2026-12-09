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
