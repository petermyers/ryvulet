import type { Stream } from 'strop';
import {
  commonSteps,
  faultyStep,
  onEvents,
  outLatched,
  parallelOf,
  toRule,
  type BaseRule,
  type Compacted,
  type CompactOptions,
  type EventEnvelope,
  type EventMap,
  type EventTypeMatcher,
  type Matched,
  type Rule,
  type Stepped,
  type Uow,
} from '@ryvulet/core';
import { batchGetDynamoDB, queryAllDynamoDB } from '../queries.ts';
import type { BatchGetRequest, BatchGetResponse, Item, QueryRequest, UpdateRequest } from '../requests.ts';
import { updateDynamoDB, type DynamoDBSinkOptions } from '../sinks.ts';
import { ALL_TYPES, insertedItem, normalize } from './collected.ts';

type In<M extends EventMap, ET> = Compacted<Uow<Matched<M, ET>>>;
type Queried<M extends EventMap, ET> = In<M, ET> & { readonly queryRequest?: QueryRequest | undefined; readonly queryResponse?: Item[] };
type Fetched<M extends EventMap, ET, S> = Stepped<Queried<M, ET>, S> & {
  readonly batchGetRequest?: BatchGetRequest | undefined;
  readonly batchGetResponse?: BatchGetResponse;
};

/** An {@link update} rule. */
export interface UpdateRule<M extends EventMap, ET extends EventTypeMatcher<M>, S = never>
  extends BaseRule<M, ET>,
    Omit<DynamoDBSinkOptions, 'parallel'> {
  /** Process only the latest event per group in a batch. */
  compact?: true | CompactOptions<In<M, ET>>;
  /** Also react to changes to items written with `latched: true`; by default they are skipped (see `outLatched`). */
  skipLatched?: boolean;
  /** Query for related items (results in `uow.queryResponse`). */
  toQueryRequest?: (uow: In<M, ET>) => QueryRequest | undefined;
  /** Fan out into a uow per element, e.g. per queried item (as `uow.split`). */
  splitOn?: (uow: Queried<M, ET>) => readonly S[];
  /** Get items by key (results in `uow.batchGetResponse`). */
  toGetRequest?: (uow: Stepped<Queried<M, ET>, S>) => BatchGetRequest | undefined;
  /** The update to apply, if any. */
  toUpdateRequest: (uow: Fetched<M, ET, S>) => UpdateRequest | undefined | Promise<UpdateRequest | undefined>;
  /** Applied instead when the update's condition fails. */
  toFallbackUpdateRequest?: (uow: Fetched<M, ET, S>) => UpdateRequest | undefined | Promise<UpdateRequest | undefined>;
}

/**
 * Update related items in reaction to an event: query and/or get what is related, then
 * update it. Reacts to change events and to collected events (stored by `collect`).
 */
export function update<M extends EventMap>(): <const ET extends EventTypeMatcher<M>, S = never>(
  rule: UpdateRule<M, ET, S>,
) => Rule {
  return <const ET extends EventTypeMatcher<M>, S = never>(rule: UpdateRule<M, ET, S>) => {
    const parallel = parallelOf(rule);
    const query = queryAllDynamoDB(rule);
    const get = batchGetDynamoDB(rule);
    const updates = updateDynamoDB(rule);
    return toRule('update', rule, (uows: Stream<Uow<EventEnvelope>>) => {
      const events = uows
        .filter((uow) => rule.skipLatched === true || outLatched(uow))
        .map((uow) => {
          const item = insertedItem(uow.event, false);
          return item ? normalize(uow, item) : uow;
        });
      const queried = faultyStep(commonSteps(onEvents(events, rule), { compact: rule.compact }), parallel, (u) => ({
        ...u,
        queryRequest: rule.toQueryRequest?.(u),
      })).through(query);
      const fetched = faultyStep(commonSteps(queried, { splitOn: rule.splitOn }), parallel, (u) => ({
        ...u,
        batchGetRequest: rule.toGetRequest?.(u),
      })).through(get);
      return faultyStep(fetched, parallel, async (u) => ({
        ...u,
        updateRequest: await rule.toUpdateRequest(u),
        fallbackUpdateRequest: await rule.toFallbackUpdateRequest?.(u),
      })).through(updates);
    }, ALL_TYPES);
  };
}
