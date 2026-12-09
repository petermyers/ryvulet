// Ported from aws-lambda-stream test/unit/from/eventbridge.test.js
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { fromCron, fromEventBridge, toEventBridgeRecord } from '../src/index.ts';

describe('from/eventbridge', () => {
  // upstream runs its tests with AWS_REGION=us-west-2 and NODE_ENV=test
  beforeEach(() => {
    vi.stubEnv('AWS_REGION', 'us-west-2');
    vi.stubEnv('NODE_ENV', 'test');
  });
  afterEach(() => {
    vi.unstubAllEnvs();
  });

  it('should parse records', async () => {
    const event = toEventBridgeRecord({ type: 't1', partitionKey: '1' });

    const collected = await fromEventBridge(event).toArray();

    expect(collected.length).toBe(1);
    expect(collected[0]).toEqual({
      record: {
        'version': '0',
        'id': '0',
        'source': 'test',
        'region': 'us-west-2',
        'detail-type': 't1',
        'detail': { type: 't1', partitionKey: '1' },
      },
      event: { id: '0', type: 't1', partitionKey: '1' },
    });
  });
});

describe('from/eventbridge: edge cases', () => {
  afterEach(() => vi.unstubAllEnvs());

  it('faults a detail that is not an event', async () => {
    const record = { ...toEventBridgeRecord({ type: 't1' }), detail: { nope: 1 } };
    await expect(fromEventBridge(record).toArray()).rejects.toThrow(/detail has no string "type"/);
  });

  it('defaults the region to us-west-2', () => {
    vi.stubEnv('AWS_REGION', undefined);
    expect(toEventBridgeRecord({ type: 't1' }).region).toBe('us-west-2');
  });

  it('fromCron: the schedule input as the event, with defaults', async () => {
    const [scheduled] = await fromCron({ time: '2022-08-05T00:00:00Z', 'detail-type': 'Scheduled Event' }).toArray();
    expect(scheduled?.event).toMatchObject({ type: 'cron', timestamp: Date.parse('2022-08-05T00:00:00Z'), id: expect.any(String) });
    const [custom] = await fromCron({ type: 'nightly-report', id: 'r1', timestamp: 5 }).toArray();
    expect(custom?.event).toMatchObject({ type: 'nightly-report', id: 'r1', timestamp: 5 });
    const before = Date.now();
    const [bare] = await fromCron({ time: 'not a date' }).toArray();
    expect(bare?.event.timestamp).toBeGreaterThanOrEqual(before);
    const [none] = await fromCron({}).toArray();
    expect(none?.record).toEqual({});
  });
});
