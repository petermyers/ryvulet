import { strop, type Stream } from 'strop';
import type { SourceRecord } from '@ryvulet/core';
import type { SnsEvent, SnsRecord } from './records.ts';

/**
 * A record-only uow per SNS notification, for a hand-written `pipeline`. Meant for messages
 * within a service, as opposed to consuming other services' events.
 */
export function fromSns(event: SnsEvent): Stream<SourceRecord<SnsRecord>> {
  return strop(event.Records).map((record) => ({ record }));
}

/** Test helper: an SNS Lambda event with one notification per message. */
export function toSnsRecords(
  messages: ReadonlyArray<{ msg: string; subject?: string; attributes?: Record<string, { Type: string; Value: string }> }>,
): SnsEvent {
  return {
    Records: messages.map((m, i) => ({
      EventSource: 'aws:sns',
      Sns: {
        MessageId: `00000000-0000-0000-0000-${String(i).padStart(12, '0')}`,
        Message: m.msg,
        Subject: m.subject ?? 'TestSubject',
        MessageAttributes: m.attributes ?? {},
      },
    })),
  };
}
