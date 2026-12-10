/**
 * The trigger's rules: publish a domain event for each change to the service's table, and
 * run the reminder job.
 */
import type { Rule } from '@ryvulet/core';
import { dynamodb } from '@ryvulet/dynamodb';
import { STATUS_EVENTS, toThing, type ElementItem, type Thing, type ThingItem } from '../models/thing.ts';

/** The events the trigger sees (table changes) and publishes. */
export type TriggerEvents = {
  'thing-created': { raw: { new: ThingItem } };
  'thing-updated': { raw: { new: ThingItem; old: ThingItem } };
  // Both the change (a thing deleted from the table) and the event published for it.
  'thing-deleted': { raw?: { old: ThingItem; new?: ThingItem }; thing?: Thing };
  'element-created': { raw: { new: ElementItem } };
  'job-created': { raw: { new: { pk: string; sk: string } } };
  'thing-submitted': { thing: Thing };
  'thing-resubmitted': { thing: Thing };
  'thing-rejected': { thing: Thing };
  'thing-approved': { thing: Thing };
  'thing-reminded': { thing: Pick<Thing, 'id'> };
};

const { cdc, job } = dynamodb<TriggerEvents>();

export const rules: Rule[] = [
  cdc({
    id: 't1',
    eventType: ['thing-created', 'thing-updated', 'thing-deleted'],
    queryRelated: true, // the thing's elements are under the same pk
    toEvent: (uow) => {
      if (uow.event.type === 'thing-deleted') {
        const item = uow.event.raw?.old;
        if (!item) throw new Error(`no image in ${uow.event.id}`);
        return { type: 'thing-deleted', thing: toThing(item, uow.queryResponse ?? []) };
      }
      const item = uow.event.raw.new;
      const thing = toThing(item, uow.queryResponse ?? []);
      return { type: item.status ? STATUS_EVENTS[item.status] : 'thing-submitted', timestamp: item.timestamp, thing };
    },
  }),
  job({
    id: 'job1',
    eventType: 'job-created',
    toScanRequest: () => ({
      ExpressionAttributeNames: { '#status': 'status' },
      ExpressionAttributeValues: { ':status': 'APPROVED' },
      FilterExpression: '#status = :status',
    }),
    toEvent: (uow) => {
      const id = String(uow.scanResponse?.Item['pk']);
      return { id: `${uow.event.id}.${id}`, type: 'thing-reminded', timestamp: uow.event.timestamp, thing: { id } };
    },
  }),
];
