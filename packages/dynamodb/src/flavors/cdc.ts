import type { Stream } from 'strop';
import {
  commonSteps,
  faultyStep,
  onEvents,
  outLatched,
  parallelOf,
  publisherFor,
  toRule,
  type BaseRule,
  type Compacted,
  type CompactOptions,
  type Event,
  type EventDraft,
  type EventEnvelope,
  type EventMap,
  type EventTypeMatcher,
  type Matched,
  type Publisher,
  type Rule,
  type Uow,
} from '@ryvulet/core';
import { batchGetDynamoDB, queryAllDynamoDB, toPkQueryRequest, type DynamoDBQueryOptions } from '../queries.ts';
import type { BatchGetRequest, BatchGetResponse, Item, QueryRequest } from '../requests.ts';

type In<M extends EventMap, ET> = Compacted<Uow<Matched<M, ET>>>;
type Queried<M extends EventMap, ET> = In<M, ET> & { readonly queryRequest?: QueryRequest | undefined; readonly queryResponse?: Item[] };
type Fetched<M extends EventMap, ET> = Queried<M, ET> & {
  readonly batchGetRequest?: BatchGetRequest | undefined;
  readonly batchGetResponse?: BatchGetResponse;
};

/** A {@link cdc} rule. */
export interface CdcRule<M extends EventMap, ET extends EventTypeMatcher<M>> extends BaseRule<M, ET>, Omit<DynamoDBQueryOptions, 'parallel'> {
  /** Publishes the events (default: the one set with `setDefaultPublish`). */
  publish?: Publisher;
  /** Process only the latest event per group in a batch. */
  compact?: true | CompactOptions<In<M, ET>>;
  /** Query the items under the event's partition key (results in `uow.queryResponse`). */
  queryRelated?: boolean;
  /** Partition key attribute for `queryRelated` (default `pk`). */
  pkFn?: string;
  /** A query of your own instead (results in `uow.queryResponse`). */
  toQueryRequest?: (uow: In<M, ET>) => QueryRequest | undefined;
  /** Get items by key (results in `uow.batchGetResponse`). */
  toGetRequest?: (uow: Queried<M, ET>) => BatchGetRequest | undefined;
  /**
   * The event to publish. Its `id`, `partitionKey`, `timestamp` and `tags` default to the
   * change event's. Without it, the change event itself is published.
   */
  toEvent?: (uow: Fetched<M, ET>) => EventDraft<M> | Promise<EventDraft<M>>;
}

/**
 * Change data capture: publish an event for each change to the table, whoever made it,
 * except changes to items written with `latched: true` (see `outLatched`).
 */
export function cdc<M extends EventMap>(): <const ET extends EventTypeMatcher<M>>(rule: CdcRule<M, ET>) => Rule {
  return <const ET extends EventTypeMatcher<M>>(rule: CdcRule<M, ET>) => {
    const parallel = parallelOf(rule);
    const query = queryAllDynamoDB(rule);
    const get = batchGetDynamoDB(rule);
    return toRule('cdc', rule, (uows: Stream<Uow<EventEnvelope>>) => {
      const queried = faultyStep(commonSteps(onEvents(uows.filter(outLatched), rule), { compact: rule.compact }), parallel, (u) => ({
        ...u,
        queryRequest: rule.toQueryRequest
          ? rule.toQueryRequest(u)
          : rule.queryRelated
            ? toPkQueryRequest(u.event, rule.pkFn)
            : undefined,
      })).through(query);
      const fetched = faultyStep(queried, parallel, (u) => ({ ...u, batchGetRequest: rule.toGetRequest?.(u) })).through(get);
      const emitted = faultyStep(fetched, parallel, async (u) => {
        if (!rule.toEvent) return { ...u, emit: u.event as EventEnvelope };
        const { id, partitionKey, timestamp, tags } = u.event;
        const draft = await rule.toEvent(u);
        const emit = { id, timestamp, ...(partitionKey === undefined ? {} : { partitionKey }), ...(tags ? { tags } : {}), ...draft };
        return { ...u, emit: emit as Event<M> };
      });
      return publisherFor(rule.publish, `cdc rule ${rule.id}`)(emitted);
    });
  };
}
