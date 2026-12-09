// Ported from aws-lambda-stream test/unit/from/sqs.test.js
//
// Skipped (tributary has no record-only `fromSqs` source, nor `fromS3`/`toS3Records`):
// - 'should parse records'
// - 'should parse s3 wrapped in sns wrapped in sqs records'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { fromSqsEvent, toSqsEventRecords } from '../src/index.ts';
import { memoryClaimCheck } from '../../core/test/helpers.ts';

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

  it('redeems claim-check events when given a claim check', async () => {
    const claimCheck = memoryClaimCheck();
    const pointer = await claimCheck.store({ id: 'e1', type: 'big', timestamp: 1, data: 'payload' } as never);
    const records = toSqsEventRecords([pointer, { id: 'e2', type: 'small', timestamp: 2 }]);
    const redeemed = await fromSqsEvent(records, { claimCheck }).toArray();
    expect(redeemed.map((u) => u.event)).toMatchObject([{ type: 'big', data: 'payload' }, { type: 'small' }]);
    const unredeemed = await fromSqsEvent(records).toArray();
    expect(unredeemed[0]?.event).toHaveProperty('s3');
  });
});

describe('toSqsEventRecords', () => {
  it('takes the region from the event tags', () => {
    const [record] = toSqsEventRecords([{ type: 't', tags: { region: 'eu-west-1' } }]).Records;
    expect(record?.awsRegion).toBe('eu-west-1');
  });
});
