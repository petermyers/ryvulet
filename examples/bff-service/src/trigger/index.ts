/**
 * The trigger: reacts to changes in the service's table (its DynamoDB stream) and runs them
 * through its rules. Domain events and fault events go to the bus.
 */
import { handler, setDefaultPublish } from '@ryvulet/core';
import { fromDynamodb, type DynamoDBStreamEvent } from '@ryvulet/dynamodb';
import { publishToEventBridge } from '@ryvulet/eventbridge';
import { rules } from './rules.ts';

setDefaultPublish(publishToEventBridge());

export const handle: (event: DynamoDBStreamEvent) => Promise<'Success'> = handler(fromDynamodb, rules);
