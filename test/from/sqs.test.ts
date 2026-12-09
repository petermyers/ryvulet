// Ported from aws-lambda-stream test/unit/from/sqs.test.js
//
// Skipped (tributary has no record-only `fromSqs` source, nor `fromS3`/`toS3Records`):
// - 'should parse records'
// - 'should parse s3 wrapped in sns wrapped in sqs records'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { fromSqsEvent, toSqsEventRecords } from '../../src/index.ts';

type SqsEvents = Parameters<typeof toSqsEventRecords>[0];

describe('from/sqs', () => {
  // upstream runs its tests with AWS_REGION=us-west-2 and NODE_ENV=test
  beforeEach(() => {
    vi.stubEnv('AWS_REGION', 'us-west-2');
    vi.stubEnv('NODE_ENV', 'test');
  });
  afterEach(() => {
    vi.unstubAllEnvs();
  });

  it('should parse event records', async () => {
    // cast: upstream passes a string timestamp and a boolean skip tag, which our helper's
    // types (timestamp: number, tags: Record<string, string>) do not allow
    const event = toSqsEventRecords([
      {
        type: 'thing-created',
        timestamp: '1595616620000',
        thing: { name: 'thing1' },
      },
      {
        type: 'thing-created',
        tags: { skip: true },
      },
    ] as unknown as SqsEvents);

    const collected = await fromSqsEvent(event).toArray();

    expect(collected.length).toBe(1);
    expect(collected[0]).toEqual({
      record: {
        eventSource: 'aws:sqs',
        awsRegion: 'us-west-2',
        messageId: '00000000-0000-0000-0000-000000000000',
        body: '{"type":"thing-created","timestamp":"1595616620000","thing":{"name":"thing1"}}',
        attributes: { SentTimestamp: '1595616620000' },
      },
      event: {
        id: '00000000-0000-0000-0000-000000000000',
        type: 'thing-created',
        timestamp: '1595616620000',
        thing: { name: 'thing1' },
      },
    });
  });
});
