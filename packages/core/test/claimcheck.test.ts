import { strop } from 'strop';
import { describe, expect, it } from 'vitest';
import {
  Fault,
  isClaimCheckEvent,
  redeemClaimChecks,
  storeClaimChecks,
  type EventEnvelope,
} from '../src/index.ts';
import { memoryClaimCheck } from './helpers.ts';

const event = (id: string, extra: object = {}): EventEnvelope => ({ id, type: 't', timestamp: 1, ...extra });

describe('claim-check', () => {
  it('recognizes claim-check events', () => {
    expect(isClaimCheckEvent(event('1', { s3: { bucket: 'b', key: 'k' } }))).toBe(true);
    expect(isClaimCheckEvent(event('1', { s3: { bucket: 'b' } }))).toBe(false);
    expect(isClaimCheckEvent(event('1'))).toBe(false);
  });

  it('stores only emits that are too large, and redeems pointers', async () => {
    const claimCheck = memoryClaimCheck();
    const uows = [{ emit: event('small') }, { emit: event('big', { data: 'x'.repeat(50) }) }, {}];
    const stored = await storeClaimChecks(strop(uows), {
      claimCheck,
      tooLarge: (u) => JSON.stringify(u.emit).length > 40,
      rebuild: (u) => ({ ...u, rebuilt: true }),
      parallel: 2,
    }).toArray();
    expect(stored.map((u) => [u.emit?.id, 's3' in (u.emit ?? {}), 'rebuilt' in u])).toEqual([
      ['small', false, false],
      ['big', true, true],
      [undefined, false, false],
    ]);

    const redeemed = await redeemClaimChecks(
      strop([
        { record: 1, event: stored[1]?.emit as EventEnvelope },
        { record: 2, event: event('plain') },
      ]),
      claimCheck,
    ).toArray();
    expect(redeemed.map((u) => u.event)).toEqual([event('big', { data: 'x'.repeat(50) }), event('plain')]);
  });

  it('passes uows through without a claim check, and faults a failed redeem', async () => {
    const pointer = event('gone', { s3: { bucket: 'mem', key: 'gone' } });
    expect(await redeemClaimChecks(strop([{ record: 1, event: pointer }]), undefined).toArray()).toHaveLength(1);
    const uows = [{ emit: event('x') }];
    expect(await storeClaimChecks(strop(uows), { tooLarge: () => true, rebuild: (u) => u, parallel: 1 }).toArray()).toEqual(uows);
    const errors: unknown[] = [];
    await redeemClaimChecks(strop([{ record: 1, event: pointer }]), memoryClaimCheck())
      .errors((e) => void errors.push(e))
      .toArray();
    expect(errors[0]).toBeInstanceOf(Fault);
  });
});
