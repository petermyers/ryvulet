import { strop } from 'strop';
import { BatchGetCommand, DynamoDBDocumentClient, QueryCommand, ScanCommand } from '@aws-sdk/lib-dynamodb';
import { mockClient } from 'aws-sdk-client-mock';
import { beforeEach, describe, expect, it } from 'vitest';
import { Fault, clearClients } from '@ryvulet/core';
import {
  batchGetDynamoDB,
  queryAllDynamoDB,
  querySplitDynamoDB,
  scanSplitDynamoDB,
  toGetRequest,
  toIndexQueryRequest,
  toPkQueryRequest,
  type ScanRequest,
} from '../src/index.ts';

const ddb = mockClient(DynamoDBDocumentClient);
beforeEach(() => {
  ddb.reset();
  clearClients();
});

const query = { KeyConditionExpression: 'pk = :pk', ExpressionAttributeValues: { ':pk': '1' } };

describe('queryAllDynamoDB', () => {
  it('queries once per distinct request in an invocation; uows without a request pass through', async () => {
    ddb.on(QueryCommand).resolves({ Items: [{ n: 1 }] });
    const run = () =>
      strop([{ queryRequest: query }, { queryRequest: query }, {}]).through(queryAllDynamoDB({ tableName: 't' })).toArray();
    const out = await run();
    expect(out.map((u) => u.queryResponse)).toEqual([[{ n: 1 }], [{ n: 1 }], undefined]);
    expect(ddb.commandCalls(QueryCommand)).toHaveLength(1);
    await run(); // a new invocation queries again
    expect(ddb.commandCalls(QueryCommand)).toHaveLength(2);
  });

  it('faults a failed query, and retries it next time', async () => {
    ddb.on(QueryCommand).rejectsOnce(new Error('down')).resolves({ Items: [] });
    const errors: Fault[] = [];
    const out = await strop([{ pipeline: 'p', queryRequest: query }, { pipeline: 'p', queryRequest: query }])
      .through(queryAllDynamoDB({ tableName: 't', parallel: 1 }))
      .errors((e) => void errors.push(e as Fault))
      .toArray();
    expect(errors[0]?.uow).toMatchObject({ pipeline: 'p' });
    expect(out.map((u) => u.queryResponse)).toEqual([[]]);
  });
});

describe('batchGetDynamoDB', () => {
  it('adds batchGetResponse', async () => {
    ddb.on(BatchGetCommand).resolves({ Responses: { t: [{ pk: '1' }] } });
    const batchGetRequest = { RequestItems: { t: { Keys: [{ pk: '1' }] } } };
    const out = await strop([{ batchGetRequest }, {}]).through(batchGetDynamoDB()).toArray();
    expect(out[0]?.batchGetResponse).toEqual({ Responses: { t: [{ pk: '1' }] }, attempts: 1 });
    expect(out[1]?.batchGetResponse).toBeUndefined();
  });
});

describe('scanSplitDynamoDB / querySplitDynamoDB', () => {
  it('emits a uow per item, across pages, in order', async () => {
    ddb
      .on(ScanCommand)
      .resolvesOnce({ Items: [{ n: 1 }, { n: 2 }], LastEvaluatedKey: { pk: 'a' } })
      .resolvesOnce({ Items: [{ n: 3 }] });
    const out = await strop<{ id: string; scanRequest?: ScanRequest }>([{ id: 'x', scanRequest: {} }, { id: 'y' }]).through(scanSplitDynamoDB({ tableName: 't' })).toArray();
    expect(out.map((u) => [u.id, u.scanResponse?.Item])).toEqual([
      ['x', { n: 1 }],
      ['x', { n: 2 }],
      ['x', { n: 3 }],
      ['y', undefined],
    ]);
    expect(out[2]?.scanRequest?.ExclusiveStartKey).toEqual({ pk: 'a' });
  });

  it('stops at Limit, and faults a failed page', async () => {
    ddb.on(QueryCommand).resolvesOnce({ Items: [{ n: 1 }, { n: 2 }], LastEvaluatedKey: { pk: 'a' } }).rejects(new Error('down'));
    const limited = await strop([{ querySplitRequest: { ...query, Limit: 2 } }]).through(querySplitDynamoDB({ tableName: 't' })).toArray();
    expect(limited).toHaveLength(2);

    ddb.reset();
    ddb.on(QueryCommand).resolvesOnce({ Items: [{ n: 1 }], LastEvaluatedKey: { pk: 'a' } }).rejects(new Error('down'));
    const errors: unknown[] = [];
    const out = await strop([{ querySplitRequest: query }])
      .through(querySplitDynamoDB({ tableName: 't' }))
      .errors((e) => void errors.push(e))
      .toArray();
    expect(out).toHaveLength(1);
    expect(errors[0]).toBeInstanceOf(Fault);
  });
});

describe('request helpers', () => {
  const event = { id: 'e', type: 't', timestamp: 1, partitionKey: 'p1' };
  it('build pk, index and foreign-key requests', () => {
    expect(toPkQueryRequest(event)).toMatchObject({ ExpressionAttributeNames: { '#pk': 'pk' }, ExpressionAttributeValues: { ':pk': 'p1' } });
    expect(toIndexQueryRequest(event, 'gsi1', 'data')).toMatchObject({ IndexName: 'gsi1', ExpressionAttributeNames: { '#pk': 'data' } });
    expect(toGetRequest({ a: 'thing|1', b: '', c: 2 }, ['a', 'b', 'c', 'd'], 't')).toEqual({
      RequestItems: { t: { Keys: [{ pk: '1', sk: 'thing' }] } },
    });
  });
});
