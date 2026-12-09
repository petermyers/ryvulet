import {
  BatchGetCommand,
  DynamoDBDocumentClient,
  PutCommand,
  QueryCommand,
  ScanCommand,
  UpdateCommand,
} from '@aws-sdk/lib-dynamodb';
import { mockClient } from 'aws-sdk-client-mock';
import { beforeEach, describe, expect, it } from 'vitest';
import { clearClients } from '@ryvulet/core';
import { DynamoDBConnector } from '../src/index.ts';

describe('DynamoDBConnector', () => {
  const ddb = mockClient(DynamoDBDocumentClient);
  beforeEach(() => {
    ddb.reset();
    clearClients();
  });

  it('defaults the table name, and a request can override it', async () => {
    ddb.on(PutCommand).resolves({});
    const connector = new DynamoDBConnector({ tableName: 't1' });
    await connector.put({ Item: { pk: '1' } });
    await connector.put({ TableName: 't2', Item: { pk: '2' } });
    expect(ddb.commandCalls(PutCommand).map((c) => c.args[0].input.TableName)).toEqual(['t1', 't2']);
  });

  it('resolves {} for a failed update condition, unless throwConditionFailure', async () => {
    const failure = Object.assign(new Error('stale'), { name: 'ConditionalCheckFailedException' });
    ddb.on(UpdateCommand).rejects(failure);
    const request = { Key: { pk: '1' }, UpdateExpression: 'SET #a = :a' };
    expect(await new DynamoDBConnector({ tableName: 't' }).update(request)).toEqual({});
    await expect(new DynamoDBConnector({ tableName: 't', throwConditionFailure: true }).update(request)).rejects.toThrow('stale');
    ddb.on(UpdateCommand).rejects(new Error('boom'));
    await expect(new DynamoDBConnector({ tableName: 't' }).update(request)).rejects.toThrow('boom');
  });

  it('queryAll follows pages until the end or Limit', async () => {
    ddb
      .on(QueryCommand)
      .resolvesOnce({ Items: [{ n: 1 }], LastEvaluatedKey: { pk: 'a' } })
      .resolvesOnce({ Items: [{ n: 2 }], LastEvaluatedKey: { pk: 'b' } })
      .resolvesOnce({ Items: [{ n: 3 }] });
    const connector = new DynamoDBConnector({ tableName: 't' });
    expect(await connector.queryAll({ KeyConditionExpression: 'pk = :pk' })).toEqual([{ n: 1 }, { n: 2 }, { n: 3 }]);
    expect(ddb.commandCalls(QueryCommand).map((c) => c.args[0].input.ExclusiveStartKey)).toEqual([undefined, { pk: 'a' }, { pk: 'b' }]);

    ddb.reset();
    ddb.on(QueryCommand).resolves({ Items: [{ n: 1 }, { n: 2 }], LastEvaluatedKey: { pk: 'a' } });
    expect(await connector.queryAll({ KeyConditionExpression: 'pk = :pk', Limit: 2 })).toHaveLength(2);
    expect(ddb.commandCalls(QueryCommand)).toHaveLength(1);
  });

  it('scans', async () => {
    ddb.on(ScanCommand).resolves({ Items: [{ n: 1 }], Count: 1 });
    expect(await new DynamoDBConnector({ tableName: 't' }).scan()).toMatchObject({ Items: [{ n: 1 }] });
    expect(ddb.commandCalls(ScanCommand)[0]?.args[0].input.TableName).toBe('t');
  });

  it('batchGet retries unprocessed keys and combines the responses', async () => {
    ddb
      .on(BatchGetCommand)
      .resolvesOnce({ Responses: { t: [{ pk: '1' }] }, UnprocessedKeys: { t: { Keys: [{ pk: '2' }] } } })
      .resolvesOnce({ Responses: { t: [{ pk: '2' }] }, UnprocessedKeys: {} });
    const connector = new DynamoDBConnector({ retryConfig: { maxRetries: 2, retryWait: 1 } });
    const result = await connector.batchGet({ RequestItems: { t: { Keys: [{ pk: '1' }, { pk: '2' }] } } });
    expect(result).toEqual({ Responses: { t: [{ pk: '1' }, { pk: '2' }] }, attempts: 2 });
    expect(ddb.commandCalls(BatchGetCommand)[1]?.args[0].input.RequestItems).toEqual({ t: { Keys: [{ pk: '2' }] } });
  });

  it('batchGet gives up after maxRetries', async () => {
    ddb.on(BatchGetCommand).resolves({ Responses: {}, UnprocessedKeys: { t: { Keys: [{ pk: '1' }] } } });
    const connector = new DynamoDBConnector({ retryConfig: { maxRetries: 1, retryWait: 1 } });
    await expect(connector.batchGet({ RequestItems: { t: { Keys: [{ pk: '1' }] } } })).rejects.toThrow('Failed batch requests');
    expect(ddb.commandCalls(BatchGetCommand)).toHaveLength(2);
  });
});
