import { parseEvent, type ClaimCheck, type ClaimCheckEvent, type EventEnvelope } from '@ryvulet/core';
import { S3Connector, type S3ConnectorOptions } from './connector.ts';

/** Options for {@link s3ClaimCheck}. */
export interface S3ClaimCheckOptions extends Omit<S3ConnectorOptions, 'bucketName'> {
  /** Where to store events (default: env `CLAIMCHECK_BUCKET_NAME`, read at each store); usually the event lake. */
  bucketName?: string;
}

/**
 * The claim-check pattern on S3: an event too large to publish is stored at
 * `<region>/claimchecks/YYYY/MM/DD/HH/<id>`, and an event with only its envelope and an `s3`
 * pointer is published instead. Pass it to publishers (to store) and sources (to redeem):
 *
 * ```ts
 * publishToEventBridge({ claimCheck: s3ClaimCheck() });
 * (event: SqsEvent) => fromSqsEvent(event, { claimCheck: s3ClaimCheck() });
 * ```
 */
export function s3ClaimCheck(options: S3ClaimCheckOptions = {}): ClaimCheck {
  const connector = new S3Connector({
    ...options,
    additionalClientOpts: { followRegionRedirects: true, ...options.additionalClientOpts },
  });
  return {
    async store(event: EventEnvelope): Promise<ClaimCheckEvent> {
      const bucket = options.bucketName ?? process.env['CLAIMCHECK_BUCKET_NAME'];
      if (!bucket) throw new Error('No claim-check bucket: pass bucketName or set CLAIMCHECK_BUCKET_NAME');
      const key = claimCheckKey(event, new Date());
      await connector.putObject({ Bucket: bucket, Key: key, Body: JSON.stringify(event) });
      const { id, type, partitionKey, timestamp, tags } = event;
      return { id, type, ...(partitionKey === undefined ? {} : { partitionKey }), timestamp, ...(tags ? { tags } : {}), s3: { bucket, key } };
    },
    async redeem(event: ClaimCheckEvent): Promise<EventEnvelope> {
      const { Body } = await connector.getObject({ Bucket: event.s3.bucket, Key: event.s3.key });
      return { id: event.id, ...parseEvent(Body) };
    },
  };
}

/** `<region>/claimchecks/YYYY/MM/DD/HH/<id>`, in UTC. */
export function claimCheckKey(event: EventEnvelope, at: Date): string {
  const pad = (n: number) => String(n).padStart(2, '0');
  return [
    process.env['AWS_REGION'],
    'claimchecks',
    at.getUTCFullYear(),
    pad(at.getUTCMonth() + 1),
    pad(at.getUTCDate()),
    pad(at.getUTCHours()),
    event.id,
  ].join('/');
}
