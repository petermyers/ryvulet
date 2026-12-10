/** The listener's rules: save the things from domain events in the service's table. */
import type { Rule } from '@ryvulet/core';
import { dynamodb } from '@ryvulet/dynamodb';
import { toUpdateRequest, type Thing } from '../models/thing.ts';

/** The events the listener consumes. */
export type ListenerEvents = {
  'thing-submitted': { thing: Thing };
  'thing-created': { thing: Thing };
  'thing-updated': { thing: Thing };
  'thing-deleted': { thing: Thing };
};

const { materialize } = dynamodb<ListenerEvents>();

export const rules: Rule[] = [
  materialize({
    id: 'm1',
    eventType: ['thing-submitted', 'thing-created', 'thing-updated', 'thing-deleted'],
    toUpdateRequest: (uow) => toUpdateRequest(uow.event),
  }),
];
