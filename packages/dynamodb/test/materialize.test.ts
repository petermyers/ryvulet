import { strop } from 'strop';
import { DynamoDBDocumentClient, UpdateCommand } from '@aws-sdk/lib-dynamodb';
import { mockClient } from 'aws-sdk-client-mock';
import { beforeEach, describe, expect, expectTypeOf, it } from 'vitest';
import { Fault, clearClients, type EventEnvelope, type Uow } from '@ryvulet/core';
import { dynamodb, timestampCondition, updateExpression } from '../src/index.ts';

type Thing = { id: string; name: string };
type Events = {
  'thing-created': { thing: Thing };
  'thing-deleted': { thing: Thing; reason: string };
  'order-placed': { order: { id: string; total: number } };
};
const { materialize } = dynamodb<Events>();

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
      // @ts-expect-error Key is required
      toUpdateRequest: () => ({ UpdateExpression: 'SET #a = :a' }),
    });
  });
});

describe('materialize: runtime', () => {
  const ddb = mockClient(DynamoDBDocumentClient);
  beforeEach(() => {
    ddb.reset();
    clearClients();
  });

  it('updates only matching events, in order, and faults the failures', async () => {
    ddb.on(UpdateCommand).resolves({ Attributes: { ok: true } });
    const rule = materialize({
      id: 'm1',
      eventType: ['thing-created'],
      tableName: 'entities',
      toUpdateRequest: (u) => {
        if (u.event.thing.id === 'bad') throw new Error('cannot map');
        return { Key: { pk: u.event.thing.id }, ...updateExpression({ name: u.event.thing.name }) };
      },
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
    expect(ddb.commandCalls(UpdateCommand).map((c) => c.args[0].input)).toEqual([
      { TableName: 'entities', Key: { pk: 'a' }, ...updateExpression({ name: 'A' }) },
      { TableName: 'entities', Key: { pk: 'c' }, ...updateExpression({ name: 'C' }) },
    ]);
    expect((out[0] as Uow & { updateResponse: unknown }).updateResponse).toEqual({ Attributes: { ok: true } });
    expect(faults.map((f) => [f.message, 'event' in f.uow && f.uow.event?.id])).toEqual([['cannot map', '3']]);
    expect(rule.handles('thing-created')).toBe(true);
    expect(rule.handles('order-placed')).toBe(false);
  });

  it('a failed condition applies the fallback update', async () => {
    ddb
      .on(UpdateCommand, { Key: { pk: 'a' } })
      .rejectsOnce(Object.assign(new Error('stale'), { name: 'ConditionalCheckFailedException' }))
      .on(UpdateCommand, { Key: { pk: 'fallback' } })
      .resolves({});
    const rule = materialize({
      id: 'm1',
      eventType: 'thing-created',
      toUpdateRequest: (u) => ({ Key: { pk: u.event.thing.id }, UpdateExpression: 'SET a = :a', ...timestampCondition() }),
      toFallbackUpdateRequest: () => ({ Key: { pk: 'fallback' }, UpdateExpression: 'SET b = :b' }),
    });
    await rule.pipeline(strop([uow({ id: '1', type: 'thing-created', timestamp: 1, thing: { id: 'a', name: 'A' } })])).toArray();
    expect(ddb.commandCalls(UpdateCommand).map((c) => c.args[0].input.Key)).toEqual([{ pk: 'a' }, { pk: 'fallback' }]);
  });

  it('splitOn fans out, typed; compact keeps the latest per partition key', async () => {
    ddb.on(UpdateCommand).resolves({});
    const rule = materialize({
      id: 'm1',
      eventType: 'order-placed',
      compact: true,
      splitOn: (u) => [u.event.order.id, `${u.event.order.id}-copy`],
      toUpdateRequest: (u) => {
        expectTypeOf(u.split).toEqualTypeOf<string>();
        return { Key: { pk: u.split, n: u.splitOnItemNumber }, UpdateExpression: 'SET a = :a' };
      },
    });
    const order = (id: string, timestamp: number, key: string) =>
      uow({ id, type: 'order-placed', timestamp, partitionKey: key, order: { id, total: 1 } });
    await rule.pipeline(strop([order('o1', 2, 'k1'), order('o2', 1, 'k1'), order('o3', 1, 'k2')])).toArray();
    expect(ddb.commandCalls(UpdateCommand).map((c) => c.args[0].input.Key)).toEqual([
      { pk: 'o1', n: 1 },
      { pk: 'o1-copy', n: 2 },
      { pk: 'o3', n: 1 },
      { pk: 'o3-copy', n: 2 },
    ]);
  });
});
