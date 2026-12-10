import { strop, type Stream } from 'strop';
import { afterEach, describe, expect, it, vi } from 'vitest';
import {
  Fault,
  assemble,
  handler,
  type EventEnvelope,
  type FaultEvent,
  type Publisher,
  type PublishUow,
  type Rule,
  type SourceUow,
  type Uow, setDefaultPublish } from '../src/index.ts';

const event = (id: string, type = 'thing-created'): EventEnvelope => ({ id, type, timestamp: 1 });
const head = (...events: EventEnvelope[]): Stream<SourceUow> =>
  strop(events.map((e) => ({ record: { raw: e.id }, event: e })));

/** A rule that runs `f` on every uow of type `type`. */
function rule(id: string, f: (uow: Uow) => void | Promise<void> = () => {}, type?: string): Rule {
  return {
    id,
    flavor: 'test',
    handles: (t) => !type || t === type,
    pipeline: (uows) =>
      uows
        .filter((u) => !type || u.event.type === type)
        .map(async (u) => {
          try {
            await f(u);
          } catch (e) {
            throw new Fault(e, u);
          }
          return u;
        })
        .parallel(2),
  };
}

/** A publisher that records what it is given. */
function recorder() {
  const published: EventEnvelope[] = [];
  const publish: Publisher = <U extends PublishUow>(uows: Stream<U>) => uows.tap((u) => void (u.emit && published.push(u.emit)));
  return { published, publish };
}

afterEach(() => vi.unstubAllEnvs());

describe('assemble', () => {
  it('gives every rule every uow, as its own copy tagged with the rule id', async () => {
    const seen: Array<[string, string]> = [];
    const out = await assemble(head(event('1'), event('2')), [
      rule('a', (u) => void seen.push([u.pipeline, u.event.id])),
      rule('b', (u) => void seen.push([u.pipeline, u.event.id])),
    ]).toArray();
    expect(seen.toSorted()).toEqual([['a', '1'], ['a', '2'], ['b', '1'], ['b', '2']]);
    expect(out.map((u) => `${u.pipeline}:${u.event.id}`).toSorted()).toEqual(['a:1', 'a:2', 'b:1', 'b:2']);
  });

  it('drops events no rule handles before fan-out', async () => {
    const seen: string[] = [];
    const all: Rule = { id: 'all', flavor: 'test', handles: (t) => t === 'a', pipeline: (uows) => uows.tap((u) => void seen.push(u.event.id)) };
    const out = await assemble(head(event('1', 'a'), event('2', 'b')), [all]).toArray();
    expect(seen).toEqual(['1']);
    expect(out.map((u) => u.event.id)).toEqual(['1']);
  });

  it('publishes faults at the end, in the aws-lambda-stream fault event shape', async () => {
    vi.stubEnv('AWS_LAMBDA_FUNCTION_NAME', 'fn');
    const { published, publish } = recorder();
    const order: string[] = [];
    const out = await assemble(
      head(event('1'), event('2')),
      [
        rule('a', (u) => {
          order.push(`a:${u.event.id}`);
          if (u.event.id === '1') throw new TypeError('bad thing');
        }),
      ],
      { publish },
    )
      .tap(() => order.push('output'))
      .toArray();
    expect(out.map((u) => u.event.id)).toEqual(['2']);
    expect(published).toHaveLength(1);
    const fault = published[0] as FaultEvent;
    expect(fault).toMatchObject({
      type: 'fault',
      tags: { functionname: 'fn', pipeline: 'a' },
      err: { name: 'TypeError', message: 'bad thing' },
      uow: { pipeline: 'a', record: { raw: '1' }, event: { id: '1' } },
    });
    expect(fault.id).toMatch(/^[0-9a-f-]{36}$/);
    expect(order).toEqual(['a:1', 'a:2', 'output']); // faults published after everything else
  });

  it('collects faults raised by the source itself', async () => {
    const { published, publish } = recorder();
    const source = strop<SourceUow>((ctl) => {
      ctl.error(new Fault(new Error('undecodable'), { record: 'r', event: event('x') }));
      ctl.push({ record: 'ok', event: event('1') });
      ctl.end();
    });
    const out = await assemble(source, [rule('a')], { publish }).toArray();
    expect(out.map((u) => u.event.id)).toEqual(['1']);
    expect(published.map((e) => (e as FaultEvent).err.message)).toEqual(['undecodable']);
  });

  it('fails when there are faults but nothing to publish them with', async () => {
    await expect(assemble(head(event('1')), [rule('a', () => { throw new Error('x'); })]).done()).rejects.toThrow(
      /1 fault\(s\) but no publisher/,
    );
  });

  it('publishes faults with the default publisher when there is no publish option', async () => {
    const fallback = recorder();
    const own = recorder();
    setDefaultPublish(fallback.publish);
    try {
      const failing = rule('a', () => { throw new Error('x'); });
      await assemble(head(event('1')), [failing]).done();
      await assemble(head(event('2')), [failing], { publish: own.publish }).done();
      expect(fallback.published.map((e) => e.type)).toEqual(['fault']);
      expect(own.published.map((e) => e.type)).toEqual(['fault']);
    } finally {
      setDefaultPublish(undefined);
    }
  });

  it('retryable errors fail the stream instead of becoming faults', async () => {
    const throttled = Object.assign(new Error('slow down'), { name: 'ThrottlingException' });
    const run = (env: string) => {
      vi.stubEnv('STREAM_RETRY_ENABLED', env);
      const { publish } = recorder();
      return assemble(head(event('1')), [rule('a', () => { throw throttled; })], { publish }).done();
    };
    await expect(run('true')).rejects.toBe(throttled);
    await expect(run('false')).resolves.toBeUndefined(); // published as a fault instead
  });

  it('a fault while publishing faults fails the stream', async () => {
    const broken = new Error('bus down');
    const publish: Publisher = (uows) => uows.map((u) => Promise.reject(new Fault(broken, u))).parallel(1);
    await expect(assemble(head(event('1')), [rule('a', () => { throw new Error('x'); })], { publish }).done()).rejects.toBe(broken);
  });

  it('other errors fail the stream', async () => {
    const boom = new Error('boom');
    const broken: Rule = { ...rule('a'), pipeline: (s) => s.map(() => { throw boom; }) };
    await expect(assemble(head(event('1')), [broken]).done()).rejects.toBe(boom);
  });

  it('enabled and disabled pipelines, from options or the environment', async () => {
    const ids = (s: Stream<Uow>) => s.map((u) => u.pipeline).toArray().then((a) => [...new Set(a)].sort());
    const rules = [rule('a'), rule('b'), rule('c')];
    expect(await ids(assemble(head(event('1')), rules, { enabledPipelines: ['a', 'c'] }))).toEqual(['a', 'c']);
    expect(await ids(assemble(head(event('1')), rules, { disabledPipelines: ['b'] }))).toEqual(['a', 'c']);
    vi.stubEnv('ENABLED_PIPELINES', ' b , c ');
    vi.stubEnv('DISABLED_PIPELINES', 'c');
    expect(await ids(assemble(head(event('1')), rules))).toEqual(['b']);
  });

  it('with no rules, returns an empty stream without reading the source', async () => {
    const produce = vi.fn();
    const source = strop<SourceUow>(produce);
    expect(await assemble(source, []).toArray()).toEqual([]);
    expect(produce).not.toHaveBeenCalled();
    expect(() => source.toSource()).toThrow(/already been consumed/); // released
  });

  it('the slowest rule paces the source (backpressure)', async () => {
    let read = 0;
    const source = strop<SourceUow>((ctl) => {
      read++;
      ctl.push({ record: read, event: event(String(read)) });
      if (read === 50) ctl.end();
      else ctl.next();
    });
    let maxAhead = 0;
    let slowDone = 0;
    await assemble(source, [
      rule('fast'),
      rule('slow', async () => {
        maxAhead = Math.max(maxAhead, read - slowDone);
        await new Promise((r) => setTimeout(r, 1));
        slowDone++;
      }),
    ]).done();
    expect(read).toBe(50);
    expect(maxAhead).toBeLessThan(10); // not all 50 read ahead of the slow rule
  });
});

describe('handler', () => {
  it('runs the rules over the source and resolves Success', async () => {
    const seen: string[] = [];
    const handle = handler(
      (e: { ids: string[] }) => head(...e.ids.map((id) => event(id))),
      [rule('a', (u) => void seen.push(u.event.id))],
    );
    await expect(handle({ ids: ['1', '2'] })).resolves.toBe('Success');
    expect(seen).toEqual(['1', '2']);
  });
});
