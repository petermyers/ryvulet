import { strop, type Stream } from 'strop';
import { Fault, faultyStep, outSkip, parseEvent, type EventEnvelope, type SourceRecord, type SourceUow } from '@ryvulet/core';
import { S3Connector, type S3ConnectorOptions } from './connector.ts';
import type { S3Event, S3EventRecord, SqsSnsS3Event, SqsSnsS3Record } from './records.ts';
import { s3Parallel } from './sinks.ts';

/** Options for {@link fromS3Event}. */
export interface FromS3EventOptions extends S3ConnectorOptions {
  /** Concurrent gets (default: env `S3_PARALLEL`, `PARALLEL`, else 8). */
  parallel?: number;
}

/**
 * A uow per S3 object created, for objects that each hold one event (an event lake, or
 * claim-checked events): S3 notifies SNS, which delivers to an SQS queue, which triggers the
 * function. Each object is fetched and parsed as an event. A notification that can't be
 * parsed, or an object that can't be fetched or parsed, is a fault.
 */
export function fromS3Event(event: SqsSnsS3Event, options: FromS3EventOptions = {}): Stream<SourceUow<EventEnvelope, SqsSnsS3Record>> {
  const connector = new S3Connector({
    ...options,
    additionalClientOpts: { followRegionRedirects: true, ...options.additionalClientOpts },
  });
  return faultyStep(
    fromSqsSnsS3(event),
    s3Parallel(options),
    async ({ record }) => {
      const Key = decodeKey(record.s3.s3.object.key);
      const { Body } = await connector.getObject({ Bucket: record.s3.s3.bucket.name, Key });
      return { record, event: { id: Key, ...parseEvent(Body) } };
    },
  ).filter(outSkip);
}

/** A record-only uow per S3 event notification record (S3 → Lambda), for a hand-written `pipeline`. */
export function fromS3(event: S3Event): Stream<SourceRecord<S3EventRecord>> {
  return strop(event.Records).map((record) => ({ record }));
}

/**
 * A record-only uow per S3 object in notifications delivered S3 → SNS → SQS → Lambda, its
 * record holding each layer. A message that can't be parsed is a fault.
 */
export function fromSqsSnsS3(event: SqsSnsS3Event): Stream<SourceRecord<SqsSnsS3Record>> {
  return strop(event.Records).flatMap((sqs): Array<SourceRecord<SqsSnsS3Record>> => {
    try {
      const sns = JSON.parse(sqs.body) as SqsSnsS3Record['sns'];
      const notification = JSON.parse(sns.Message) as Partial<S3Event>;
      return (notification.Records ?? []).map((s3) => ({ record: { sqs, sns, s3 } }));
    } catch (error) {
      throw new Fault(error, { record: sqs });
    }
  });
}

/** S3 notifications URL-encode object keys (spaces as `+`). */
function decodeKey(key: string): string {
  return decodeURIComponent(key.replace(/\+/g, ' '));
}

/** Test helper: an S3 notification for each object. */
export function toS3Records(objects: ReadonlyArray<{ bucket: string; key: string }>): { Records: S3EventRecord[] } {
  return {
    Records: objects.map((o) => ({
      eventSource: 'aws:s3',
      awsRegion: process.env['AWS_REGION'] ?? 'us-west-2',
      s3: { bucket: { name: o.bucket }, object: { key: o.key } },
    })),
  };
}

/** Test helper: the SQS event for S3 notifications delivered through SNS. */
export function toSqsSnsS3Records(objects: ReadonlyArray<{ bucket: string; key: string }>): SqsSnsS3Event {
  return { Records: [{ messageId: '0', body: JSON.stringify({ Message: JSON.stringify(toS3Records(objects)) }) }] };
}
