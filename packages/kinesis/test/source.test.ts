// Ported from aws-lambda-stream test/unit/from/kinesis.test.js
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { Fault } from '@ryvulet/core';
import { fromKinesis, toKinesisRecords, type KinesisStreamEvent } from '../src/index.ts';
import { memoryClaimCheck } from '../../core/test/helpers.ts';

describe('from/kinesis', () => {
  // upstream runs its tests with AWS_REGION=us-west-2 and NODE_ENV=test
  beforeEach(() => {
    vi.stubEnv('AWS_REGION', 'us-west-2');
    vi.stubEnv('NODE_ENV', 'test');
  });
  afterEach(() => {
    vi.unstubAllEnvs();
  });

  it('should parse records', async () => {
    const event = toKinesisRecords([
      { type: 't1', partitionKey: '1' },
      { type: 't1', partitionKey: '1', tags: { skip: true } },
    ]);

    const collected = await fromKinesis(event).toArray();

    expect(collected.length).toBe(1);
    expect(collected[0]).toEqual({
      record: {
        eventSource: 'aws:kinesis',
        awsRegion: 'us-west-2',
        eventID: 'shardId-000000000000:0',
        kinesis: {
          approximateArrivalTimestamp: undefined,
          sequenceNumber: '0',
          data: 'eyJ0eXBlIjoidDEiLCJwYXJ0aXRpb25LZXkiOiIxIn0=',
        },
      },
      event: {
        id: 'shardId-000000000000:0',
        type: 't1',
        partitionKey: '1',
      },
    });
  });

  it('test handled json parse error', async () => {
    // upstream's record has no eventID, which our record type requires
    const event = {
      Records: [
        {
          eventSource: 'aws:kinesis',
          kinesis: {
            sequenceNumber: '0',
            data: Buffer.from('{bad}').toString('base64'),
          },
        },
      ],
    } as unknown as KinesisStreamEvent;

    const errors: Error[] = [];
    const collected = await fromKinesis(event)
      .errors((err) => {
        errors.push(err);
      })
      .toArray();

    expect(collected).toEqual([]); // upstream: .tap(expect.fail)
    expect(errors.length).toBe(1);
    const err = errors[0] as Fault;
    // Intentional difference: a decode failure is a Fault carrying `{ record }`, with the
    // SyntaxError as its cause (upstream: the SyntaxError itself, with `err.uow` attached).
    expect(err).toBeInstanceOf(Fault);
    expect((err.cause as Error).name).toBe('SyntaxError');
    const expectedResponses = [
      'Expected property ', // Node 20
      'Unexpected token b', // Node 18
    ];
    expect(expectedResponses).toContain(err.message.substring(0, 18));
    expect(err.uow).not.toBeNull();
    expect(err.uow).toEqual({ record: event.Records[0] });
  });

  it('redeems claim-check events when given a claim check', async () => {
    const claimCheck = memoryClaimCheck();
    const pointer = await claimCheck.store({ id: 'e1', type: 'big', timestamp: 1, data: 'payload' } as never);
    const records = toKinesisRecords([pointer, { id: 'e2', type: 'small', timestamp: 2 }]);
    const redeemed = await fromKinesis(records, { claimCheck }).toArray();
    expect(redeemed.map((u) => u.event)).toMatchObject([{ type: 'big', data: 'payload' }, { type: 'small' }]);
    const unredeemed = await fromKinesis(records).toArray();
    expect(unredeemed[0]?.event).toHaveProperty('s3');
  });
});

describe('toKinesisRecords', () => {
  afterEach(() => vi.unstubAllEnvs());

  it('defaults the region to us-west-2, and sets the arrival time when given', () => {
    vi.stubEnv('AWS_REGION', undefined);
    const [record] = toKinesisRecords([{ type: 't' }], 123).Records;
    expect(record?.awsRegion).toBe('us-west-2');
    expect(record?.kinesis.approximateArrivalTimestamp).toBe(123);
  });
});
