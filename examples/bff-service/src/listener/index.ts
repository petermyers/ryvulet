/**
 * The listener: consumes domain events from the bus (delivered through an SQS queue) and
 * runs them through its rules. Fault events go to the bus.
 */
import { handler, setDefaultPublish } from '@ryvulet/core';
import { publishToEventBridge } from '@ryvulet/eventbridge';
import { fromSqsEvent, type SqsEvent } from '@ryvulet/sqs';
import { rules } from './rules.ts';

setDefaultPublish(publishToEventBridge());

export const handle: (event: SqsEvent) => Promise<'Success'> = handler(fromSqsEvent, rules);
