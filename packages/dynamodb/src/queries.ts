import type { Stream } from 'strop';
import { Fault, faulty, type EventEnvelope, type FaultUow } from '@ryvulet/core';
import { DynamoDBConnector, type DynamoDBConnectorOptions } from './connector.ts';
import type { BatchGetRequest, BatchGetResponse, Item, QueryRequest, QueryResponse, ScanRequest } from './requests.ts';

/** Options for the query steps. */
export interface DynamoDBQueryOptions extends DynamoDBConnectorOptions {
  /** Concurrent requests (default: env `QUERY_PARALLEL` / `GET_PARALLEL` / `SCAN_PARALLEL`, `PARALLEL`, else 4). */
  parallel?: number;
}

function parallelOf(options: DynamoDBQueryOptions, name: string): number {
  return options.parallel ?? (Number(process.env[name]) || Number(process.env['PARALLEL']) || 4);
}

function connectorFor(options: DynamoDBQueryOptions): DynamoDBConnector {
  return new DynamoDBConnector({
    ...options,
    tableName: options.tableName ?? process.env['EVENT_TABLE_NAME'] ?? process.env['ENTITY_TABLE_NAME'],
  });
}

/**
 * Run `f` once per distinct request within one invocation (the stream), sharing the result.
 * Not across invocations: a warm Lambda must not serve stale results.
 */
function memoized<Q, R>(f: (request: Q) => Promise<R>): (request: Q) => Promise<R> {
  const cache = new Map<string, Promise<R>>();
  return (request) => {
    const key = JSON.stringify(request);
    let result = cache.get(key);
    if (!result) {
      result = f(request);
      cache.set(key, result);
      result.catch(() => cache.delete(key));
    }
    return result;
  };
}

/** Every item each uow's `queryRequest` matches, as `queryResponse`. Uows without one pass through. */
export function queryAllDynamoDB(
  options: DynamoDBQueryOptions = {},
): <U extends { readonly queryRequest?: QueryRequest | undefined } & FaultUow>(
  uows: Stream<U>,
) => Stream<U & { queryResponse?: Item[] }> {
  const connector = connectorFor(options);
  const parallel = parallelOf(options, 'QUERY_PARALLEL');
  return (uows) => {
    const query = memoized((request: QueryRequest) => connector.queryAll(request));
    return uows
      .map((uow) => faulty(uow, async (u) => (u.queryRequest ? { ...u, queryResponse: await query(u.queryRequest) } : u)))
      .parallel(parallel);
  };
}

/** The items for each uow's `batchGetRequest`, as `batchGetResponse`. Uows without one pass through. */
export function batchGetDynamoDB(
  options: DynamoDBQueryOptions = {},
): <U extends { readonly batchGetRequest?: BatchGetRequest | undefined } & FaultUow>(
  uows: Stream<U>,
) => Stream<U & { batchGetResponse?: BatchGetResponse }> {
  const connector = connectorFor(options);
  const parallel = parallelOf(options, 'GET_PARALLEL');
  return (uows) => {
    const get = memoized((request: BatchGetRequest) => connector.batchGet(request));
    return uows
      .map((uow) =>
        faulty(uow, async (u) => (u.batchGetRequest ? { ...u, batchGetResponse: await get(u.batchGetRequest) } : u)),
      )
      .parallel(parallel);
  };
}

/** One page's details, with one of its items. */
export type SplitResponse = Omit<QueryResponse, 'Items'> & { Item: Item };

/** Page through a query or scan, emitting a uow per item. */
async function* split<U extends FaultUow, Q extends { ExclusiveStartKey?: Item | undefined; Limit?: number | undefined }>(
  uow: U,
  request: Q,
  page: (request: Q) => Promise<QueryResponse>,
  toUow: (request: Q, response: SplitResponse) => U,
): AsyncGenerator<U> {
  let cursor = request.ExclusiveStartKey;
  let count = 0;
  do {
    const params = { ...request, ExclusiveStartKey: cursor };
    let response: QueryResponse;
    try {
      response = await page(params);
    } catch (error) {
      throw new Fault(error, uow);
    }
    const { Items = [], ...rest } = response;
    count += Items.length;
    cursor = rest.LastEvaluatedKey && (!request.Limit || count < request.Limit) ? rest.LastEvaluatedKey : undefined;
    for (const Item of Items) yield toUow(params, { ...rest, Item });
  } while (cursor);
}

/**
 * Scan for each uow's `scanRequest`, emitting a uow per item found (as `scanResponse.Item`).
 * Uows without one pass through.
 */
export function scanSplitDynamoDB(
  options: DynamoDBQueryOptions = {},
): <U extends { readonly scanRequest?: ScanRequest | undefined } & FaultUow>(
  uows: Stream<U>,
) => Stream<U & { scanResponse?: SplitResponse }> {
  const connector = connectorFor({ ...options, tableName: options.tableName ?? process.env['TABLE_NAME'] });
  const parallel = parallelOf(options, 'SCAN_PARALLEL');
  return <U extends { readonly scanRequest?: ScanRequest | undefined } & FaultUow>(uows: Stream<U>) =>
    uows
      .map((uow): AsyncIterable<U & { scanResponse?: SplitResponse }> | [U] =>
        uow.scanRequest
          ? split(
              uow as U & { scanResponse?: SplitResponse },
              uow.scanRequest,
              (r) => connector.scan(r),
              (scanRequest, scanResponse) => ({ ...uow, scanRequest, scanResponse }),
            )
          : [uow],
      )
      .parallel(parallel);
}

/**
 * Query for each uow's `querySplitRequest`, emitting a uow per item found (as
 * `querySplitResponse.Item`). Uows without one pass through.
 */
export function querySplitDynamoDB(
  options: DynamoDBQueryOptions = {},
): <U extends { readonly querySplitRequest?: QueryRequest | undefined } & FaultUow>(
  uows: Stream<U>,
) => Stream<U & { querySplitResponse?: SplitResponse }> {
  const connector = connectorFor({ ...options, tableName: options.tableName ?? process.env['TABLE_NAME'] });
  const parallel = parallelOf(options, 'SCAN_PARALLEL');
  return <U extends { readonly querySplitRequest?: QueryRequest | undefined } & FaultUow>(uows: Stream<U>) =>
    uows
      .map((uow): AsyncIterable<U & { querySplitResponse?: SplitResponse }> | [U] =>
        uow.querySplitRequest
          ? split(
              uow as U & { querySplitResponse?: SplitResponse },
              uow.querySplitRequest,
              (r) => connector.queryPage(r),
              (querySplitRequest, querySplitResponse) => ({ ...uow, querySplitRequest, querySplitResponse }),
            )
          : [uow],
      )
      .parallel(parallel);
}

/** A consistent query for the items under the event's partition key. */
export function toPkQueryRequest(event: EventEnvelope, pkFn = 'pk'): QueryRequest {
  return {
    KeyConditionExpression: '#pk = :pk',
    ExpressionAttributeNames: { '#pk': pkFn },
    ExpressionAttributeValues: { ':pk': event.partitionKey },
    ConsistentRead: true,
  };
}

/** A query of an index, for the items whose `indexFn` attribute is the event's partition key. */
export function toIndexQueryRequest(event: EventEnvelope, indexName: string, indexFn: string): QueryRequest {
  return {
    IndexName: indexName,
    KeyConditionExpression: '#pk = :pk',
    ExpressionAttributeNames: { '#pk': indexFn },
    ExpressionAttributeValues: { ':pk': event.partitionKey },
    ConsistentRead: false,
  };
}

/**
 * Get the items that `item`'s foreign keys refer to: each `fks` attribute holds
 * `<discriminator>|<pk>`, the key `{ pk, sk: discriminator }`. Empty attributes are skipped.
 */
export function toGetRequest(item: Item, fks: readonly string[], tableName: string): BatchGetRequest {
  const Keys = fks.flatMap((fk) => {
    const value: unknown = item[fk];
    if (typeof value !== 'string' || value === '') return [];
    const [sk, pk] = value.split('|');
    return [{ pk, sk }];
  });
  return { RequestItems: { [tableName]: { Keys } } };
}
