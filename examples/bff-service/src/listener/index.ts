/**
 * The listener: consumes domain events from the bus (delivered through an SQS queue) and
 * saves the things they carry in the service's table.
 */
import { handler, type Rule } from '@ryvulet/core';
import { dynamodb } from '@ryvulet/dynamodb';
import { publishToEventBridge } from '@ryvulet/eventbridge';
import { fromSqsEvent, type SqsEvent } from '@ryvulet/sqs';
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

export const handle: (event: SqsEvent) => Promise<'Success'> = handler(fromSqsEvent, rules, { publish: publishToEventBridge() });
