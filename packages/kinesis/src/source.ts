import { strop, type Stream } from 'strop';
import type { KinesisStreamEvent, KinesisStreamRecord } from './records.ts';
import type { EventEnvelope } from '@ryvulet/core';
import type { SourceUow } from '@ryvulet/core';
import { compress } from '@ryvulet/core';
import { decode, outSkip, parseEvent } from '@ryvulet/core';

/** A uow per Kinesis record, its data parsed as an event (id: the record's eventID). */
export function fromKinesis(event: KinesisStreamEvent): Stream<SourceUow<EventEnvelope, KinesisStreamRecord>> {
  return strop(event.Records)
    .map((record) =>
      decode(record, () => ({
        id: record.eventID,
        ...parseEvent(Buffer.from(record.kinesis.data, 'base64').toString('utf8')),
      })),
    )
    .filter(outSkip);
}

/** Test helper: a Kinesis Lambda event carrying `events`. */
export function toKinesisRecords(events: readonly object[], approximateArrivalTimestamp?: number): KinesisStreamEvent {
  return {
    Records: events.map((e, i) => ({
      eventSource: 'aws:kinesis',
      eventID: `shardId-000000000000:${i}`,
      awsRegion: process.env['AWS_REGION'] ?? 'us-west-2',
      kinesis: {
        sequenceNumber: `${i}`,
        data: Buffer.from(JSON.stringify(e, compress())).toString('base64'),
        ...(approximateArrivalTimestamp === undefined ? {} : { approximateArrivalTimestamp }),
      },
    })),
  };
}
