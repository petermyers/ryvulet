import { afterEach, describe, expect, it, vi } from 'vitest';
import { Fault } from '@ryvulet/core';
import { fromFirehose, toFirehoseRecords, type FirehoseTransformationEvent } from '../src/index.ts';
import { memoryClaimCheck } from '../../core/test/helpers.ts';

describe('fromFirehose', () => {
  afterEach(() => vi.unstubAllEnvs());

  it('parses records, using the recordId unless the event has an id, and skips skipped events', async () => {
    const event = toFirehoseRecords([{ type: 't1' }, { id: 'e2', type: 't2' }, { type: 't3', tags: { skip: true } }], 123);
    const uows = await fromFirehose(event).toArray();
    expect(uows.map((u) => u.event)).toEqual([
      { id: '0', type: 't1' },
      { id: 'e2', type: 't2' },
    ]);
    expect(uows[0]?.record).toEqual({ recordId: '0', data: event.records[0]?.data, approximateArrivalTimestamp: 123 });
  });

  it('faults a record that is not JSON', async () => {
    const event: FirehoseTransformationEvent = {
      invocationId: 'i',
      deliveryStreamArn: 'a',
      records: [{ recordId: '0', data: Buffer.from('{bad}').toString('base64') }],
    };
    const errors: Error[] = [];
    expect(await fromFirehose(event).errors((e) => void errors.push(e)).toArray()).toEqual([]);
    expect(errors[0]).toBeInstanceOf(Fault);
    expect((errors[0] as Fault).uow).toEqual({ record: event.records[0] });
  });

  it('redeems claim-check events when given a claim check', async () => {
    const claimCheck = memoryClaimCheck();
    const pointer = await claimCheck.store({ id: 'e1', type: 'big', timestamp: 1, data: 'payload' } as never);
    const uows = await fromFirehose(toFirehoseRecords([pointer]), { claimCheck }).toArray();
    expect(uows[0]?.event).toMatchObject({ type: 'big', data: 'payload' });
  });

  it('toFirehoseRecords defaults the region', () => {
    vi.stubEnv('AWS_REGION', undefined);
    expect(toFirehoseRecords([]).region).toBe('us-west-2');
    vi.stubEnv('AWS_REGION', 'eu-west-1');
    const event = toFirehoseRecords([{ type: 't' }]);
    expect(event.region).toBe('eu-west-1');
    expect(event.records[0]).not.toHaveProperty('approximateArrivalTimestamp');
  });
});
