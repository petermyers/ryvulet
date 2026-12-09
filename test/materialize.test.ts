import { strop } from 'strop';
import { describe, expect, expectTypeOf, it } from 'vitest';
import { Fault, flavors, type EventEnvelope, type UpdateRequest, type Uow } from '../src/index.ts';

type Thing = { id: string; name: string };
type Events = {
  'thing-created': { thing: Thing };
  'thing-deleted': { thing: Thing; reason: string };
  'order-placed': { order: { id: string; total: number } };
};
const { materialize } = flavors<Events>();

const uow = (event: EventEnvelope & Record<string, unknown>): Uow => ({ pipeline: 'test', record: {}, event });

describe('materialize: types', () => {
  it('a list of event types narrows uow.event to exactly those events', () => {
    materialize({
      id: 'm1',
      eventType: ['thing-created', 'thing-deleted'],
      toUpdateRequest: (u) => {
        expectTypeOf(u.event.type).toEqualTypeOf<'thing-created' | 'thing-deleted'>();
        expectTypeOf(u.event.thing).toEqualTypeOf<Thing>();
        if (u.event.type === 'thing-deleted') expectTypeOf(u.event.reason).toEqualTypeOf<string>();
        // @ts-expect-error order-placed is not handled by this rule
        void u.event.order;
        return { Key: { pk: u.event.thing.id }, UpdateExpression: 'SET x = :x' };
      },
    });
  });

  it('a single type narrows to that event', () => {
    materialize({
      id: 'm2',
      eventType: 'order-placed',
      toUpdateRequest: (u) => {
        expectTypeOf(u.event.order.total).toEqualTypeOf<number>();
        return { Key: { pk: u.event.order.id }, UpdateExpression: 'SET x = :x' };
      },
    });
  });

  it('a RegExp gives every event, narrowed by checking type', () => {
    materialize({
      id: 'm3',
      eventType: /thing-.*/,
      filters: [(u) => u.event.type !== 'order-placed'],
      toUpdateRequest: (u) => {
        expectTypeOf(u.event.type).toEqualTypeOf<keyof Events>();
        if (u.event.type === 'order-placed') return { Key: { pk: u.event.order.id }, UpdateExpression: '' };
        return { Key: { pk: u.event.thing.id }, UpdateExpression: '' };
      },
    });
  });

  it('rejects unknown event types and bad requests', () => {
    // @ts-expect-error not a declared event type
    materialize({ id: 'x', eventType: 'thing-updated', toUpdateRequest: () => ({ Key: {}, UpdateExpression: '' }) });
    materialize({
      id: 'y',
      eventType: 'thing-created',
      // @ts-expect-error UpdateExpression is required
      toUpdateRequest: () => ({ Key: {} }),
    });
  });
});

describe('materialize: runtime', () => {
  it('updates only matching events, in order, and faults the failures', async () => {
    const written: UpdateRequest[] = [];
    const rule = materialize({
      id: 'm1',
      eventType: ['thing-created'],
      toUpdateRequest: (u) => {
        if (u.event.thing.id === 'bad') throw new Error('cannot map');
        return { Key: { pk: u.event.thing.id }, UpdateExpression: 'SET #n = :n' };
      },
      update: async (request) => void written.push(request),
    });
    const input = strop([
      uow({ id: '1', type: 'thing-created', timestamp: 1, thing: { id: 'a', name: 'A' } }),
      uow({ id: '2', type: 'order-placed', timestamp: 2, order: { id: 'o', total: 1 } }),
      uow({ id: '3', type: 'thing-created', timestamp: 3, thing: { id: 'bad', name: 'B' } }),
      uow({ id: '4', type: 'thing-created', timestamp: 4, thing: { id: 'c', name: 'C' } }),
    ]);
    const faults: Fault[] = [];
    const out = await rule.pipeline(input).catch(Fault, (f) => void faults.push(f)).toArray();
    expect(out.map((u) => u.event.id)).toEqual(['1', '4']);
    expect(written.map((r) => r.Key['pk'])).toEqual(['a', 'c']);
    expect(faults.map((f) => [f.message, 'event' in f.uow && f.uow.event?.id])).toEqual([['cannot map', '3']]);
    expect(rule.handles('thing-created')).toBe(true);
    expect(rule.handles('order-placed')).toBe(false);
  });
});
