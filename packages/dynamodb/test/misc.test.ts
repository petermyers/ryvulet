import { BatchGetCommand, DynamoDBDocumentClient, PutCommand, QueryCommand } from '@aws-sdk/lib-dynamodb';
import { mockClient } from 'aws-sdk-client-mock';
import { strop } from 'strop';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { clearClients, Fault } from '@ryvulet/core';
import {
  DynamoDBConnector,
  fromDynamodb,
  pkCondition,
  putDynamoDB,
  toDynamodbRecords,
  ttlOf,
  updateExpression,
  type DynamoDBStreamRecord,
} from '../src/index.ts';

const ddb = mockClient(DynamoDBDocumentClient);
beforeEach(() => {
  ddb.reset();
  clearClients();
});
afterEach(() => vi.unstubAllEnvs());

describe('DynamoDBConnector: missing response fields', () => {
  it('queryAll treats a page without Items as empty', async () => {
    ddb.on(QueryCommand).resolves({});
    expect(await new DynamoDBConnector({ tableName: 't' }).queryAll({ KeyConditionExpression: 'pk = :pk' })).toEqual([]);
  });

  it('batchGet treats a response without Responses or UnprocessedKeys as empty', async () => {
    ddb.on(BatchGetCommand).resolves({});
    expect(await new DynamoDBConnector({}).batchGet({ RequestItems: {} })).toEqual({ Responses: {}, attempts: 1 });
  });
});

describe('sinks', () => {
  it('updateExpression: removes nulls, adds and deletes set values, aliases odd names', () => {
    expect(updateExpression({ 'a-b': null, tags: new Set(['x']), tags_delete: 'y', other_delete: new Set(['z']), skip: undefined })).toEqual({
      ExpressionAttributeNames: { '#a_x2d_b': 'a-b', '#tags': 'tags', '#other': 'other' },
      ExpressionAttributeValues: { ':tags': new Set(['x']), ':tags_delete': new Set(['y']), ':other_delete': new Set(['z']) },
      UpdateExpression: 'REMOVE #a_x2d_b ADD #tags :tags DELETE #tags :tags_delete, #other :other_delete',
      ReturnValues: 'ALL_NEW',
    });
  });

  it('pkCondition', () => {
    expect(pkCondition()).toEqual({ ConditionExpression: 'attribute_not_exists(pk)' });
    expect(pkCondition('id')).toEqual({ ConditionExpression: 'attribute_not_exists(id)' });
  });

  it('putDynamoDB puts each putRequest; uows without one pass through; failures are faults', async () => {
    ddb.on(PutCommand).resolvesOnce({}).rejects(new Error('boom'));
    const put = putDynamoDB({ tableName: 't', parallel: 1 });
    const uows = [{ id: 1, putRequest: { Item: { pk: '1' } } }, { id: 2 }, { id: 3, putRequest: { Item: { pk: '3' } } }];
    const faults: unknown[] = [];
    const out = await put(strop(uows))
      .catch(Fault, (f) => void faults.push(f.uow))
      .toArray();
    expect(out).toEqual([{ ...uows[0], putResponse: {} }, uows[1]]);
    expect(faults).toEqual([uows[2]]);
    expect(ddb.commandCalls(PutCommand)[0]?.args[0].input).toEqual({ TableName: 't', Item: { pk: '1' } });
  });

  it('ttlOf takes a function of the uow', () => {
    expect(ttlOf((u: { event: { timestamp: number } }) => u.event.timestamp + 1, { event: { timestamp: 5 } })).toBe(6);
  });
});

describe('fromDynamodb: edge cases', () => {
  const S = (s: string) => ({ S: s });
  const record = (r: Partial<DynamoDBStreamRecord> & Pick<DynamoDBStreamRecord, 'eventName' | 'dynamodb'>): DynamoDBStreamRecord => ({
    eventID: 'e1',
    ...r,
  });

  it('numeric keys, no region, no creation time', async () => {
    const [uow] = await fromDynamodb({
      Records: [record({ eventName: 'INSERT', dynamodb: { Keys: { pk: { N: '7' } }, NewImage: { pk: { N: '7' }, sk: S('Thing') } } })],
    }).toArray();
    expect(uow?.event).toMatchObject({ type: 'thing-created', partitionKey: '7', timestamp: 0, tags: { region: '' } });
  });

  it('a record without a string key, or without images, is a fault', async () => {
    const faults: string[] = [];
    await fromDynamodb(
      {
        Records: [
          record({ eventName: 'INSERT', dynamodb: { Keys: {}, NewImage: { sk: S('thing') } } }),
          record({ eventName: 'INSERT', dynamodb: { Keys: { pk: S('1') } } }),
        ],
      },
      { ignoreReplicas: false },
    )
      .catch(Fault, (f) => void faults.push(f.message))
      .done();
    expect(faults).toEqual(['Expected a string attribute "pk"', expect.stringMatching(/needs a NewImage or OldImage/)]);
  });

  it('drops the extra MODIFY a global table makes when adding aws:rep:updateregion', async () => {
    vi.stubEnv('AWS_REGION', 'us-east-1');
    const keys = { pk: S('1') };
    const base = { pk: S('1'), sk: S('thing') };
    const rep = { 'aws:rep:updateregion': S('us-east-1') };
    const out = await fromDynamodb({
      Records: [
        record({ eventName: 'MODIFY', dynamodb: { Keys: keys, NewImage: { ...base, ...rep }, OldImage: base } }),
        record({ eventName: 'MODIFY', dynamodb: { Keys: keys, NewImage: { ...base, ...rep }, OldImage: { ...base, ...rep } } }),
      ],
    }).toArray();
    expect(out).toHaveLength(1);
  });

  it('ignoreTtlExpiredEvents: without userIdentity, compares the ttl to the creation time', async () => {
    const keys = { pk: S('1') };
    const old = (ttl: string) => ({ pk: S('1'), sk: S('thing'), ttl: { N: ttl } });
    const out = await fromDynamodb(
      {
        Records: [
          record({ eventName: 'INSERT', dynamodb: { Keys: keys, NewImage: old('0') } }),
          record({ eventName: 'REMOVE', dynamodb: { Keys: keys, OldImage: old('0') } }), // expired (no creation time: 0)
          record({ eventName: 'REMOVE', dynamodb: { Keys: keys, OldImage: old('100'), ApproximateCreationDateTime: 50 } }),
          record({ eventName: 'REMOVE', dynamodb: { Keys: keys, OldImage: { pk: S('1'), sk: S('thing') } } }),
        ],
      },
      { ignoreTtlExpiredEvents: true },
    ).toArray();
    expect(out.map((u) => u.event.type)).toEqual(['thing-created', 'thing-deleted', 'thing-deleted']);
  });

  it('a MODIFY with deleted false before and after is an update', async () => {
    const image = { pk: S('1'), sk: S('thing'), deleted: { BOOL: false } };
    const [uow] = await fromDynamodb({ Records: [record({ eventName: 'MODIFY', dynamodb: { Keys: { pk: S('1') }, NewImage: image, OldImage: image } })] }, { ignoreReplicas: false }).toArray();
    expect(uow?.event.type).toBe('thing-updated');
  });

  it('toDynamodbRecords defaults the region to us-west-2', () => {
    vi.stubEnv('AWS_REGION', undefined);
    expect(toDynamodbRecords([{ timestamp: 1, keys: { pk: '1' }, newImage: { pk: '1' } }]).Records[0]?.awsRegion).toBe('us-west-2');
  });
});
