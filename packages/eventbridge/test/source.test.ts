// Ported from aws-lambda-stream test/unit/from/eventbridge.test.js
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { fromEventBridge, toEventBridgeRecord } from '../src/index.ts';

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
});
