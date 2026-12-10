import { DynamoDBDocumentClient, QueryCommand, ScanCommand } from '@aws-sdk/lib-dynamodb';
import { EventBridgeClient, PutEventsCommand } from '@aws-sdk/client-eventbridge';
import { mockClient } from 'aws-sdk-client-mock';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { clearClients } from '@ryvulet/core';
import { toDynamodbRecords } from '@ryvulet/dynamodb';
import { handle } from '../src/trigger/index.ts';

describe('trigger', () => {
  const ddb = mockClient(DynamoDBDocumentClient);
  const eb = mockClient(EventBridgeClient);
  beforeEach(() => {
    ddb.reset();
    eb.reset();
    clearClients();
    vi.stubEnv('AWS_REGION', 'us-west-2');
    vi.stubEnv('BUS_NAME', 'bus');
    eb.on(PutEventsCommand).resolves({ FailedEntryCount: 0, Entries: [] });
  });
  afterEach(() => vi.unstubAllEnvs());

  const published = () =>
    eb.commandCalls(PutEventsCommand).flatMap((c) => (c.args[0].input.Entries ?? []).map((e) => JSON.parse(e.Detail ?? '{}')));

  const thingItem = { pk: '1', sk: 'thing', discriminator: 'thing', name: 'Thing One', status: 'APPROVED', timestamp: 1548967022000 };

  it('publishes the thing, with its elements, for a change made by a command', async () => {
    ddb.on(QueryCommand).resolves({
      Items: [thingItem, { pk: '1', sk: 'elements|e1', discriminator: 'element', name: 'Element One' }],
    });
    const events = toDynamodbRecords([{ timestamp: 1548967023, keys: { pk: '1', sk: 'thing' }, newImage: { ...thingItem, latched: null } }]);
    expect(await handle(events)).toBe('Success');
    expect(published()).toEqual([
      expect.objectContaining({
        type: 'thing-approved',
        partitionKey: '1',
        timestamp: 1548967022000,
        thing: { id: '1', name: 'Thing One', status: 'APPROVED', timestamp: 1548967022000, elements: [{ id: 'e1', name: 'Element One' }] },
        tags: expect.objectContaining({ pipeline: 't1', region: 'us-west-2' }),
      }),
    ]);
  });

  it('does not echo changes the listener made', async () => {
    const events = toDynamodbRecords([{ timestamp: 1, keys: { pk: '1', sk: 'thing' }, newImage: { ...thingItem, latched: true } }]);
    expect(await handle(events)).toBe('Success');
    expect(published()).toEqual([]);
  });

  it('publishes thing-deleted for a deleted thing', async () => {
    ddb.on(QueryCommand).resolves({ Items: [] });
    const events = toDynamodbRecords([{ timestamp: 1, keys: { pk: '1', sk: 'thing' }, oldImage: thingItem }]);
    await handle(events);
    expect(published()).toEqual([expect.objectContaining({ type: 'thing-deleted', thing: expect.objectContaining({ id: '1' }) })]);
    expect(published()[0]).not.toHaveProperty('raw');
  });

  it('runs a job: an event per approved thing', async () => {
    ddb.on(ScanCommand).resolves({ Items: [{ pk: 'a' }, { pk: 'b' }] });
    const events = toDynamodbRecords([
      { timestamp: 1, keys: { pk: 'j1', sk: 'job' }, newImage: { pk: 'j1', sk: 'job', discriminator: 'job', timestamp: 1 } },
    ]);
    await handle(events);
    expect(published().map((e: { id: string; type: string }) => [e.id, e.type])).toEqual([
      ['0.a', 'thing-reminded'],
      ['0.b', 'thing-reminded'],
    ]);
    expect(ddb.commandCalls(ScanCommand)[0]?.args[0].input.FilterExpression).toBe('#status = :status');
  });

  it("faults a change to an item that doesn't match its schema", async () => {
    const { status: _status, ...rest } = thingItem;
    const events = toDynamodbRecords([
      { timestamp: 1, keys: { pk: '1', sk: 'thing' }, newImage: { ...rest, status: 'LOST', latched: null } },
    ]);
    expect(await handle(events)).toBe('Success');
    const [fault] = published();
    expect(fault).toMatchObject({
      type: 'fault',
      err: { name: 'SchemaValidationError', message: expect.stringContaining('(thing-created) doesn\'t match its schema: status:') },
    });
    expect(published()).toHaveLength(1);
  });
});
