import { strop } from 'strop';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { Fault, adornStandardTags, batchWithSize, envTags } from '../src/index.ts';

type U = { record: number; size?: number };
const sizes = (uows: Array<{ id: number; size?: number }>) =>
  batchWithSize(
    strop(uows.map(({ id, size }): U => (size === undefined ? { record: id } : { record: id, size }))),
    (u) => u.size,
    { batchSize: 3, maxRequestSize: 10 },
  )
    .map((b): Array<number> | string => b.map((u) => u.record))
    .errors((e) => (e instanceof Fault ? `fault ${String((e.uow as U).record)}` : undefined))
    .toArray();

describe('batchWithSize', () => {
  it('batches by count and by size', async () => {
    expect(await sizes([1, 2, 3, 4].map((id) => ({ id, size: 1 })))).toEqual([[1, 2, 3], [4]]);
    expect(await sizes([{ id: 1, size: 6 }, { id: 2, size: 4 }, { id: 3, size: 1 }])).toEqual([[1, 2], [3]]);
  });

  it('passes on uows with nothing to send at once, and faults oversized ones', async () => {
    expect(await sizes([{ id: 1, size: 1 }, { id: 2 }, { id: 3, size: 11 }, { id: 4, size: 1 }])).toEqual([
      [2],
      'fault 3',
      [1, 4],
    ]);
    expect(await sizes([])).toEqual([]);
  });
});

describe('standard tags', () => {
  afterEach(() => vi.unstubAllEnvs());

  it('adds env tags; the event wins', () => {
    vi.stubEnv('AWS_REGION', 'us-west-2');
    vi.stubEnv('STAGE', 'dev');
    vi.stubEnv('NODE_ENV', 'test');
    const event = adornStandardTags({ id: '1', type: 't', timestamp: 1, tags: { stage: 'mine' } }, 'p1');
    expect(event.tags).toEqual({ ...envTags('p1'), skip: 'true', stage: 'mine' });
    expect(envTags(undefined)).toMatchObject({ region: 'us-west-2', pipeline: 'undefined', account: 'undefined' });
  });
});

describe('batchWithSize: maxEntrySize', () => {
  it('faults entries over the entry limit, and batches the rest by request size', async () => {
    const out = await batchWithSize(
      strop([{ record: 1, size: 4 }, { record: 2, size: 6 }, { record: 3, size: 4 }, { record: 4, size: 4 }]),
      (u) => u.size,
      { batchSize: 10, maxRequestSize: 10, maxEntrySize: 5 },
    )
      .map((b): number[] | string => b.map((u) => u.record))
      .errors(() => 'fault')
      .toArray();
    expect(out).toEqual(['fault', [1, 3], [4]]);
  });
});
