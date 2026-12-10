/**
 * The listener: consumes domain events from the bus (delivered through an SQS queue) and
 * runs them through its rules. Events that don't match their schema, and any other failures,
 * become fault events on the bus.
 */
import { handler, setDefaultPublish } from '@ryvulet/core';
import { publishToEventBridge } from '@ryvulet/eventbridge';
import { fromSqsEvent, type SqsEvent } from '@ryvulet/sqs';
import { rules, schemas } from './rules.ts';

setDefaultPublish(publishToEventBridge());

export const handle: (event: SqsEvent) => Promise<'Success'> = handler(fromSqsEvent, rules, { schemas });
