import type { Stream } from 'strop';
import type { PutRequest, UpdateRequest } from './requests.ts';
import { DynamoDBConnector, type DynamoDBConnectorOptions } from './connector.ts';
import { faulty } from '@ryvulet/core';
import type { FaultUow } from '@ryvulet/core';
import { ratelimited, type RateOptions } from '@ryvulet/core';

/**
 * The update expression for setting every property of `item`: `null` removes the attribute,
 * a `Set` is added to a set attribute, and a key ending in `_delete` removes its values
 * from the set attribute without the suffix. `undefined` properties are skipped.
 */
export function updateExpression(item: Record<string, unknown>): Required<
  Pick<UpdateRequest, 'ExpressionAttributeNames' | 'ExpressionAttributeValues' | 'UpdateExpression'>
> & { ReturnValues: 'ALL_NEW' } {
  const names: Record<string, string> = {};
  const values: Record<string, unknown> = {};
  const set: string[] = [];
  const remove: string[] = [];
  const add: string[] = [];
  const del: string[] = [];
  for (const [key, value] of Object.entries(item)) {
    if (value === undefined) continue;
    const isDelete = key.endsWith('_delete');
    const name = isDelete ? key.slice(0, -'_delete'.length) : key;
    const alias = name.replace(/[^a-z0-9_]/gi, (c) => `_x${c.charCodeAt(0).toString(16)}_`);
    names[`#${alias}`] = name;
    if (value === null) {
      remove.push(`#${alias}`);
    } else if (isDelete) {
      values[`:${alias}_delete`] = value instanceof Set ? value : new Set([value]);
      del.push(`#${alias} :${alias}_delete`);
    } else if (value instanceof Set) {
      values[`:${alias}`] = value;
      add.push(`#${alias} :${alias}`);
    } else {
      values[`:${alias}`] = value;
      set.push(`#${alias} = :${alias}`);
    }
  }
  const parts = [
    set.length > 0 ? `SET ${set.join(', ')}` : '',
    remove.length > 0 ? `REMOVE ${remove.join(', ')}` : '',
    add.length > 0 ? `ADD ${add.join(', ')}` : '',
    del.length > 0 ? `DELETE ${del.join(', ')}` : '',
  ].filter(Boolean);
  return {
    ExpressionAttributeNames: names,
    ExpressionAttributeValues: values,
    UpdateExpression: parts.join(' '),
    ReturnValues: 'ALL_NEW',
  };
}

/** Only update if the stored item is older (optimistic concurrency on `timestamp`). */
export function timestampCondition(fieldName = 'timestamp'): { ConditionExpression: string } {
  return { ConditionExpression: `attribute_not_exists(#${fieldName}) OR #${fieldName} < :${fieldName}` };
}

/** Only put if no item with this key exists yet. */
export function pkCondition(fieldName = 'pk'): { ConditionExpression: string } {
  return { ConditionExpression: `attribute_not_exists(${fieldName})` };
}

/** Options for {@link updateDynamoDB} and {@link putDynamoDB}. */
export interface DynamoDBSinkOptions extends DynamoDBConnectorOptions, RateOptions {
  /** Concurrent requests (default: env `UPDATE_PARALLEL`, `PARALLEL`, else 4). */
  parallel?: number;
}

/** What `updateDynamoDB` reads from a uow. */
export interface UpdateUow {
  readonly updateRequest?: UpdateRequest | undefined;
  /** Applied instead if the update's condition fails (the stored item is newer). */
  readonly fallbackUpdateRequest?: UpdateRequest | undefined;
}

/**
 * Apply each uow's `updateRequest` (uows without one pass through), adding
 * `updateResponse`. If the update's condition fails and there is a `fallbackUpdateRequest`,
 * that is applied instead. Failures are faults.
 */
export function updateDynamoDB(
  options: DynamoDBSinkOptions = {},
): <U extends UpdateUow & FaultUow>(uows: Stream<U>) => Stream<U & { updateResponse?: { Attributes?: Record<string, unknown> } }> {
  const connector = new DynamoDBConnector(options);
  const parallel = options.parallel ?? (Number(process.env['UPDATE_PARALLEL']) || Number(process.env['PARALLEL']) || 4);
  return (uows) =>
    ratelimited(uows, options)
      .map((uow) =>
        faulty(uow, async (u) => {
          if (!u.updateRequest) return u;
          let updateResponse = await connector.update(u.updateRequest);
          if (Object.keys(updateResponse).length === 0 && u.fallbackUpdateRequest) {
            updateResponse = await connector.update(u.fallbackUpdateRequest);
          }
          return { ...u, updateResponse };
        }),
      )
      .parallel(parallel);
}

/** Put each uow's `putRequest` (uows without one pass through), adding `putResponse`. */
export function putDynamoDB(
  options: DynamoDBSinkOptions = {},
): <U extends { readonly putRequest?: PutRequest | undefined } & FaultUow>(uows: Stream<U>) => Stream<U & { putResponse?: unknown }> {
  const connector = new DynamoDBConnector({
    ...options,
    tableName: options.tableName ?? process.env['EVENT_TABLE_NAME'] ?? process.env['ENTITY_TABLE_NAME'],
  });
  const parallel = options.parallel ?? (Number(process.env['UPDATE_PARALLEL']) || Number(process.env['PARALLEL']) || 4);
  return (uows) =>
    ratelimited(uows, options)
      .map((uow) => faulty(uow, async (u) => (u.putRequest ? { ...u, putResponse: await connector.put(u.putRequest) } : u)))
      .parallel(parallel);
}
