import { strop, type Stream } from 'strop';
import { compress, decode, outSkip, parseEvent, redeemClaimChecks, type EventEnvelope, type SourceOptions, type SourceUow } from '@ryvulet/core';
import type { FirehoseRecord, FirehoseTransformationEvent } from './records.ts';

/**
 * A uow per record of a Firehose data transformation, its data parsed as an event (id: the
 * recordId, unless the event has one). Claim-check events are redeemed when
 * `options.claimCheck` is given. Use with {@link firehoseHandler}.
 */
export function fromFirehose(event: FirehoseTransformationEvent, options: SourceOptions = {}): Stream<SourceUow<EventEnvelope, FirehoseRecord>> {
  const uows = strop(event.records)
    .map((record) => decode(record, () => ({ id: record.recordId, ...parseEvent(Buffer.from(record.data, 'base64').toString('utf8')) })))
    .filter(outSkip);
  return redeemClaimChecks(uows, options.claimCheck);
}

/** Test helper: a Firehose transformation event carrying `events`. */
export function toFirehoseRecords(events: readonly object[], approximateArrivalTimestamp?: number): FirehoseTransformationEvent {
  return {
    invocationId: 'invocationIdExample',
    deliveryStreamArn: 'arn:aws:firehose:TEST',
    region: process.env['AWS_REGION'] ?? 'us-west-2',
    records: events.map((e, i) => ({
      recordId: `${i}`,
      data: Buffer.from(JSON.stringify(e, compress())).toString('base64'),
      ...(approximateArrivalTimestamp === undefined ? {} : { approximateArrivalTimestamp }),
    })),
  };
}
