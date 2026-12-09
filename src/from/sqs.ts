import { strop, type Stream } from 'strop';
import type { SqsEvent, SqsRecord } from '../aws/records.ts';
import type { EventEnvelope } from '../events.ts';
import type { SourceUow } from '../uow.ts';
import { compress } from '../util/compression.ts';
import { decode, outSkip, parseEvent } from './decode.ts';

/** A uow per SQS message, its body parsed as an event (id: the messageId). */
export function fromSqsEvent(event: SqsEvent): Stream<SourceUow<EventEnvelope, SqsRecord>> {
  return strop(event.Records)
    .map((record) => decode(record, () => ({ id: record.messageId, ...parseEvent(record.body) })))
    .filter(outSkip);
}

/** Test helper: an SQS Lambda event with one message per body. */
export function toSqsRecords(messages: ReadonlyArray<{ body: string; timestamp?: number; region?: string }>): SqsEvent {
  return {
    Records: messages.map((m, i) => ({
      eventSource: 'aws:sqs',
      messageId: `00000000-0000-0000-0000-${String(i).padStart(12, '0')}`,
      body: m.body,
      attributes: { SentTimestamp: String(m.timestamp ?? 1545082649183) },
      awsRegion: m.region ?? 'us-west-2',
    })),
  };
}

/** Test helper: an SQS Lambda event carrying `events`. */
export function toSqsEventRecords(events: ReadonlyArray<{ timestamp?: number; tags?: Record<string, string> }>): SqsEvent {
  return toSqsRecords(
    events.map((e) => ({
      body: JSON.stringify(e, compress()),
      ...(e.timestamp === undefined ? {} : { timestamp: e.timestamp }),
      ...(e.tags?.['region'] === undefined ? {} : { region: e.tags['region'] }),
    })),
  );
}
