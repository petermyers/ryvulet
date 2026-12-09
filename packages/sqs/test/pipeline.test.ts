import type { Stream } from 'strop';
import { afterEach, describe, expect, expectTypeOf, it, vi } from 'vitest';
import { assemble, faulty, handler, pipeline, type EventEnvelope, type Publisher, type PublishUow, type RecordUow } from '@ryvulet/core';
import { fromSqs, fromSqsEvent, toSqsEventRecords, toSqsRecords, type SqsRecord } from '../src/index.ts';

afterEach(() => vi.unstubAllEnvs());

/** A publisher that records the fault events it is given. */
function recorder(): { published: EventEnvelope[]; publish: Publisher } {
  const published: EventEnvelope[] = [];
  const publish: Publisher = <U extends PublishUow>(uows: Stream<U>) =>
    uows.tap((u) => void (u.emit && published.push(u.emit)));
  return { published, publish };
}

describe('pipeline over records', () => {
  it('gets every record, typed, and faults per uow', async () => {
    const seen: string[] = [];
    const { published, publish } = recorder();
    const handle = handler(
      fromSqs,
      [
        pipeline({
          id: 'p1',
          pipeline: (uows) =>
            uows
              .map((u) =>
                faulty(u, (v) => {
                  expectTypeOf(v.record).toEqualTypeOf<SqsRecord>();
                  if (v.record.body === 'bad') throw new Error('bad body');
                  seen.push(v.record.body);
                  return v;
                }),
              )
              .parallel(1),
        }),
      ],
      { publish },
    );
    expect(await handle(toSqsRecords([{ body: 'one' }, { body: 'bad' }, { body: 'two' }]))).toBe('Success');
    expect(seen).toEqual(['one', 'two']);
    expect(published).toEqual([expect.objectContaining({ type: 'fault', tags: expect.objectContaining({ pipeline: 'p1' }) })]);
  });

  it('runs with assemble too, and records are never prefiltered', async () => {
    const rule = pipeline<SqsRecord>({ id: 'p2', pipeline: (uows) => uows });
    expect(rule.handles('any-type')).toBe(true);
    const out = await assemble(fromSqs(toSqsRecords([{ body: 'x' }])), [rule]).toArray();
    expect(out).toEqual([expect.objectContaining({ pipeline: 'p2', record: expect.objectContaining({ body: 'x' }) })]);
  });
});

describe('pipeline over typed events', () => {
  type Events = { 'thing-submitted': { thing: { id: string } }; 'thing-deleted': { reason: string } };
  const custom = pipeline<Events>();

  it('gets only its events, narrowed, after its filters', async () => {
    const ids: string[] = [];
    const rule = custom({
      id: 'p3',
      eventType: 'thing-submitted',
      filters: [(u) => u.event.thing.id !== 'skip'],
      pipeline: (uows) => uows.tap((u) => void ids.push(u.event.thing.id)),
    });
    const events = toSqsEventRecords([
      { id: '1', type: 'thing-submitted', timestamp: 1, thing: { id: 'a' } },
      { id: '2', type: 'thing-deleted', timestamp: 2, reason: 'r' },
      { id: '3', type: 'thing-submitted', timestamp: 3, thing: { id: 'skip' } },
    ]);
    const out = await assemble(fromSqsEvent(events), [rule]).toArray();
    expect(ids).toEqual(['a']);
    expect(out).toHaveLength(1);
    expect(rule.handles('thing-deleted')).toBe(false);
  });

  it('is typed against the events', () => {
    // @ts-expect-error not a declared event type
    custom({ id: 'x', eventType: 'nope', pipeline: (uows) => uows });
    custom({
      id: 'y',
      eventType: 'thing-deleted',
      // @ts-expect-error thing-deleted has no thing
      pipeline: (uows) => uows.tap((u) => u.event.thing),
    });
    // @ts-expect-error a record pipeline for SQS records can't run on an event source
    handler(fromSqsEvent, [pipeline({ id: 'z', pipeline: (uows: Stream<RecordUow<string>>) => uows })]);
  });
});
