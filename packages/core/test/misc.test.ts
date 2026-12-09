import { strop } from 'strop';
import { afterEach, describe, expect, it, vi } from 'vitest';
import {
  COMPRESSION_PREFIX,
  Fault,
  assemble,
  cachedClient,
  clearClients,
  commonSteps,
  compress,
  faulty,
  isRetryableError,
  matchesEventType,
  onEvents,
  outSourceIsSelf,
  parseEvent,
  skipTag,
  toFaultEvent,
  type EventEnvelope,
  type Publisher,
  type Rule,
  type SourceUow,
  type Uow,
} from '../src/index.ts';

afterEach(() => vi.unstubAllEnvs());

const event = (id: string, extra: Partial<EventEnvelope> = {}): EventEnvelope => ({ id, type: 't', timestamp: 1, ...extra });

describe('cachedClient', () => {
  it('compares objects in the configuration by identity, plain values by value', () => {
    clearClients();
    let created = 0;
    const create = () => ({ n: created++ });
    class Provider {}
    const fn = () => 'creds';
    const provider = new Provider();
    const config = { fn, provider, bare: Object.assign(Object.create(null) as object, { a: 1 }), list: [1, 2] };
    const a = cachedClient('svc', config, create);
    expect(cachedClient('svc', { ...config, list: [1, 2] }, create)).toBe(a);
    expect(cachedClient('svc', { ...config, provider: new Provider() }, create)).not.toBe(a);
    expect(cachedClient('svc', { ...config, fn: () => 'other' }, create)).not.toBe(a);
    expect(created).toBe(3);
  });
});

describe('decoding', () => {
  it('parseEvent rejects JSON that is not an event', () => {
    expect(parseEvent('{"type":"a","id":"1"}')).toEqual({ type: 'a', id: '1' });
    for (const json of ['null', '1', '{}', '{"type":1}']) expect(() => parseEvent(json)).toThrow(TypeError);
  });

  it('skipTag tags events only under NODE_ENV=test', () => {
    vi.stubEnv('NODE_ENV', 'test');
    expect(skipTag()).toEqual({ skip: 'true' });
    vi.stubEnv('NODE_ENV', 'production');
    expect(skipTag()).toEqual({});
  });
});

describe('matchesEventType', () => {
  it('accepts a predicate', () => {
    expect(matchesEventType((t) => t.startsWith('a'), 'abc')).toBe(true);
    expect(matchesEventType((t) => t.startsWith('a'), 'b')).toBe(false);
  });
});

describe('faults', () => {
  it('faulty passes a Fault through as it is', async () => {
    const fault = new Fault(new Error('inner'), { record: 1 });
    await expect(faulty({ record: 2 }, () => { throw fault; })).rejects.toBe(fault);
  });

  it('toFaultEvent describes the fault itself when the cause is not an Error', () => {
    const event = toFaultEvent(new Fault('just a string', { record: 1 }));
    expect(event.err).toMatchObject({ name: 'Fault', message: 'just a string' });
    expect(event.tags.pipeline).toBe('undefined');
  });

  it('isRetryableError: an object without a name or code is not retryable', () => {
    expect(isRetryableError({})).toBe(false);
  });

  it('compress leaves already compressed values alone', () => {
    const compressed = `${COMPRESSION_PREFIX}${'a'.repeat(100)}`;
    expect(JSON.parse(JSON.stringify({ v: compressed }, compress({ compressionThreshold: 1 })))).toEqual({ v: compressed });
  });
});

describe('assemble: a fault without a cause', () => {
  const head = () => strop<SourceUow>([{ record: 'r', event: event('1') }]);
  const failing: Rule = {
    id: 'a',
    flavor: 'test',
    handles: () => true,
    pipeline: (uows) => uows.map((u): Uow => { throw new Fault(undefined, u); }),
  };

  it('is what retryable is asked about', async () => {
    const retryable = vi.fn(() => true);
    await expect(assemble(head(), [failing], { retryable }).done()).rejects.toBeInstanceOf(Fault);
    expect(retryable).toHaveBeenCalledWith(expect.any(Fault));
  });

  it('fails the stream when publishing it faults', async () => {
    const publish: Publisher = (uows) => uows.map((u) => Promise.reject(new Fault(undefined, u))).parallel(1);
    await expect(assemble(head(), [failing], { publish }).done()).rejects.toBeInstanceOf(Fault);
  });
});

describe('filters', () => {
  it('outSourceIsSelf drops events tagged with this project as source', () => {
    vi.stubEnv('PROJECT', 'me');
    expect(outSourceIsSelf({ event: { tags: { source: 'me' } } })).toBe(false);
    expect(outSourceIsSelf({ event: { tags: { source: 'other' } } })).toBe(true);
    expect(outSourceIsSelf({ event: {} })).toBe(true);
    vi.stubEnv('PROJECT', undefined);
    vi.stubEnv('SERVERLESS_PROJECT', 'sls');
    expect(outSourceIsSelf({ event: { tags: { source: 'sls' } } })).toBe(false);
  });
});

describe('steps', () => {
  it('onEvents applies the rule filters', async () => {
    const uows = strop<Uow>([event('1'), event('2')].map((e) => ({ record: e.id, event: e, pipeline: 'p' })));
    const out = await onEvents(uows, { id: 'r', eventType: 't', filters: [(u) => u.event.id === '2'] }).toArray();
    expect(out.map((u) => u.event.id)).toEqual(['2']);
  });

  it('compact groups by event id when there is no partition key', async () => {
    const uows = strop<Uow>(
      [event('1', { timestamp: 2 }), event('1', { timestamp: 1 }), event('2', { partitionKey: 'k' })].map((e) => ({ record: 0, event: e, pipeline: 'p' })),
    );
    const out = (await commonSteps<Uow, never>(uows, { compact: true }).toArray()) as Array<Uow & { batch: Uow[] }>;
    expect(out.map((u) => [u.event.id, u.event.timestamp, u.batch.length])).toEqual([['1', 2, 2], ['2', 1, 1]]);
  });
});
