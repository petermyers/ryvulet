import { DynamoDBDocumentClient, UpdateCommand } from '@aws-sdk/lib-dynamodb';
import { EventBridgeClient, PutEventsCommand } from '@aws-sdk/client-eventbridge';
import { mockClient } from 'aws-sdk-client-mock';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { clearClients } from '@ryvulet/core';
import { toSqsEventRecords } from '@ryvulet/sqs';
import { handle } from '../src/listener/index.ts';

describe('listener', () => {
  const ddb = mockClient(DynamoDBDocumentClient);
  const eb = mockClient(EventBridgeClient);
  beforeEach(() => {
    ddb.reset();
    eb.reset();
    clearClients();
    vi.stubEnv('AWS_REGION', 'us-west-2');
    vi.stubEnv('ENTITY_TABLE_NAME', 'entities');
  });
  afterEach(() => vi.unstubAllEnvs());

  const event = (id: string, type: string, extra: object = {}) => ({
    id,
    type,
    partitionKey: '1',
    timestamp: 1548967022000,
    thing: { id: '1', name: 'Thing One', ...extra },
  });

  it('saves things from the events it handles, latched, and ignores the rest', async () => {
    ddb.on(UpdateCommand).resolves({});
    const records = toSqsEventRecords([event('e1', 'thing-submitted'), event('e2', 'thing-deleted'), event('e3', 'other-thing')]);
    expect(await handle(records)).toBe('Success');

    const updates = ddb.commandCalls(UpdateCommand).map((c) => c.args[0].input);
    expect(updates).toHaveLength(2);
    expect(updates[0]).toMatchObject({
      TableName: 'entities',
      Key: { pk: '1', sk: 'thing' },
      ConditionExpression: 'attribute_not_exists(#timestamp) OR #timestamp < :timestamp',
      ExpressionAttributeValues: { ':name': 'Thing One', ':status': 'SUBMITTED', ':latched': true, ':timestamp': 1548967022000 },
    });
    expect(updates[1]?.ExpressionAttributeValues).toMatchObject({ ':deleted': true });
  });

  it('publishes a fault for an event it cannot save, and carries on', async () => {
    ddb.on(UpdateCommand).rejectsOnce(new Error('boom')).resolves({});
    eb.on(PutEventsCommand).resolves({ FailedEntryCount: 0, Entries: [] });
    expect(await handle(toSqsEventRecords([event('e1', 'thing-created'), event('e2', 'thing-updated')]))).toBe('Success');
    expect(ddb.commandCalls(UpdateCommand)).toHaveLength(2);
    const detail = JSON.parse(eb.commandCalls(PutEventsCommand)[0]?.args[0].input.Entries?.[0]?.Detail ?? '{}');
    expect(detail).toMatchObject({ type: 'fault', err: { message: 'boom' }, tags: { pipeline: 'm1' } });
  });
});
