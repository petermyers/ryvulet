import { strop, type Stream } from 'strop';
import type { SqsEvent, SqsRecord } from './records.ts';
import type { EventEnvelope } from '@ryvulet/core';
import type { SourceRecord, SourceUow } from '@ryvulet/core';
import { compress } from '@ryvulet/core';
import { decode, outSkip, parseEvent, redeemClaimChecks, type SourceOptions } from '@ryvulet/core';

/** A uow per SQS message, its body parsed as an event (id: the messageId). Claim-check events are redeemed when `options.claimCheck` is given. */
export function fromSqsEvent(event: SqsEvent, options: SourceOptions = {}): Stream<SourceUow<EventEnvelope, SqsRecord>> {
  const uows = strop(event.Records)
    .map((record) => decode(record, () => ({ id: record.messageId, ...parseEvent(record.body) })))
    .filter(outSkip);
  return redeemClaimChecks(uows, options.claimCheck);
}

/**
 * A record-only uow per SQS message, for a hand-written `pipeline` (messages that aren't
 * events: commands, work items, notifications from other systems).
 */
export function fromSqs(event: SqsEvent): Stream<SourceRecord<SqsRecord>> {
  return strop(event.Records).map((record) => ({ record }));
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
export function toSqsEventRecords(events: ReadonlyArray<{ timestamp?: number; tags?: Record<string, string>; [key: string]: unknown }>): SqsEvent {
  return toSqsRecords(
    events.map((e) => ({
      body: JSON.stringify(e, compress()),
      ...(e.timestamp === undefined ? {} : { timestamp: e.timestamp }),
      ...(e.tags?.['region'] === undefined ? {} : { region: e.tags['region'] }),
    })),
  );
}
