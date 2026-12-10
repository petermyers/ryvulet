/**
 * The trigger: reacts to changes in the service's table (its DynamoDB stream) and runs them
 * through its rules. Domain events and fault events go to the bus.
 */
import { handler, setDefaultPublish } from '@ryvulet/core';
import { fromDynamodb, type DynamoDBStreamEvent } from '@ryvulet/dynamodb';
import { publishToEventBridge } from '@ryvulet/eventbridge';
import { ITEM_SCHEMAS } from '../models/thing.ts';
import { rules } from './rules.ts';

setDefaultPublish(publishToEventBridge());

export const handle: (event: DynamoDBStreamEvent) => Promise<'Success'> = handler(
  (event) => fromDynamodb(event, { schemas: ITEM_SCHEMAS }), // a change to an item that doesn't match its schema is a fault
  rules,
);
