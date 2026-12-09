import type { Stream } from 'strop';
import {
  commonSteps,
  faultyStep,
  onEvents,
  parallelOf,
  toRule,
  type BaseRule,
  type Event,
  type EventEnvelope,
  type EventMap,
  type EventTypeMatcher,
  type Matched,
  type Publisher,
  type Rule,
  type Stepped,
  type Uow,
} from '@ryvulet/core';
import { DynamoDBConnector } from '../connector.ts';
import {
  batchGetDynamoDB,
  queryAllDynamoDB,
  querySplitDynamoDB,
  scanSplitDynamoDB,
  type DynamoDBQueryOptions,
  type SplitResponse,
} from '../queries.ts';
import type { BatchGetRequest, BatchGetResponse, Item, QueryRequest, ScanRequest, UpdateRequest, UpdateResponse } from '../requests.ts';
import { updateDynamoDB, type DynamoDBSinkOptions } from '../sinks.ts';

type In<M extends EventMap, ET> = Uow<Matched<M, ET>>;
/** A uow per item the job found. */
type Found<M extends EventMap, ET> = In<M, ET> & {
  readonly scanRequest?: ScanRequest | undefined;
  readonly scanResponse?: SplitResponse;
  readonly querySplitRequest?: QueryRequest | undefined;
  readonly querySplitResponse?: SplitResponse;
};
type Queried<M extends EventMap, ET> = Found<M, ET> & { readonly queryRequest?: QueryRequest | undefined; readonly queryResponse?: Item[] };
type Fetched<M extends EventMap, ET, S> = Stepped<Queried<M, ET>, S> & {
  readonly batchGetRequest?: BatchGetRequest | undefined;
  readonly batchGetResponse?: BatchGetResponse;
};
type Updated<M extends EventMap, ET, S> = Fetched<M, ET, S> & {
  readonly updateRequest?: UpdateRequest | undefined;
  readonly updateResponse?: UpdateResponse;
};

/** A {@link job} rule. */
export interface JobRule<M extends EventMap, ET extends EventTypeMatcher<M>, S = never>
  extends Omit<BaseRule<M, ET>, 'filters'>,
    Omit<DynamoDBQueryOptions & DynamoDBSinkOptions, 'parallel'> {
  /** Conditions on the event that starts the job. */
  jobFilters?: ReadonlyArray<(uow: In<M, ET>) => boolean>;
  /** Scan for the items to process (each as `uow.scanResponse.Item`). */
  toScanRequest?: (uow: In<M, ET>) => ScanRequest | undefined;
  /** Or query for them (each as `uow.querySplitResponse.Item`). */
  toQuerySplitRequest?: (uow: In<M, ET>) => QueryRequest | undefined;
  /** Conditions on each item found. */
  filters?: ReadonlyArray<(uow: Found<M, ET>) => boolean>;
  /** Query data related to an item (results in `uow.queryResponse`). */
  toQueryRequest?: (uow: Found<M, ET>) => QueryRequest | undefined;
  /** Fan out further, e.g. per related item (as `uow.split`). */
  splitOn?: (uow: Queried<M, ET>) => readonly S[];
  /** Get items by key (results in `uow.batchGetResponse`). */
  toGetRequest?: (uow: Stepped<Queried<M, ET>, S>) => BatchGetRequest | undefined;
  /** Write back to the table. */
  toUpdateRequest?: (uow: Fetched<M, ET, S>) => UpdateRequest | undefined;
  /** Or publish an event (needs `publish`). */
  toEvent?: (uow: Updated<M, ET, S>) => Event<M> | undefined | Promise<Event<M> | undefined>;
  /** Publishes the events, e.g. `publishToEventBridge()`. */
  publish?: Publisher;
  /**
   * Record progress once per job item (e.g. the scan's `LastEvaluatedKey`), with the last
   * uow for that item; the uows are grouped by `cursorKeyFn`.
   */
  toCursorUpdateRequest?: (uow: Updated<M, ET, S>) => UpdateRequest | undefined;
  /** Groups the uows of one job (default: the job item's pk and sk). */
  cursorKeyFn?: (uow: Updated<M, ET, S>) => string;
}

/**
 * A batch job, started by an event (often a job item inserted into a table): scan or query
 * for the items to process, then for each, update the table and/or publish an event.
 */
export function job<M extends EventMap>(): <const ET extends EventTypeMatcher<M>, S = never>(rule: JobRule<M, ET, S>) => Rule {
  return <const ET extends EventTypeMatcher<M>, S = never>(rule: JobRule<M, ET, S>) => {
    if (rule.toEvent && !rule.publish) throw new TypeError(`job ${rule.id}: toEvent needs a publish option`);
    const parallel = parallelOf(rule);
    const scan = scanSplitDynamoDB(rule);
    const querySplit = querySplitDynamoDB(rule);
    const query = queryAllDynamoDB(rule);
    const get = batchGetDynamoDB(rule);
    const updates = updateDynamoDB(rule);
    const connector = new DynamoDBConnector(rule);
    const filters = rule.filters ?? [];

    return toRule('job', rule, (uows: Stream<Uow<EventEnvelope>>) => {
      const started = onEvents(uows, { ...rule, filters: rule.jobFilters ?? [] });
      const found = faultyStep(started, parallel, (u) => ({ ...u, scanRequest: rule.toScanRequest?.(u) }))
        .through(scan)
        .map((u) => u as Found<M, ET>)
        .through((s) => faultyStep(s, parallel, (u) => ({ ...u, querySplitRequest: rule.toQuerySplitRequest?.(u) })))
        .through(querySplit)
        .filter((u) => filters.every((f) => f(u)));
      const queried = faultyStep(found, parallel, (u) => ({ ...u, queryRequest: rule.toQueryRequest?.(u) })).through(query);
      const fetched = faultyStep(commonSteps(queried, { splitOn: rule.splitOn }), parallel, (u) => ({
        ...u,
        batchGetRequest: rule.toGetRequest?.(u),
      })).through(get);
      const updated = faultyStep(fetched, parallel, (u) => ({ ...u, updateRequest: rule.toUpdateRequest?.(u) })).through(updates);
      const emitted = faultyStep(updated, parallel, async (u) => ({ ...u, emit: await rule.toEvent?.(u) }));
      const published = rule.publish ? rule.publish(emitted) : emitted;
      return rule.toCursorUpdateRequest ? flushCursor(published) : published;
    });

    /** Once per job item: apply the cursor update for its last uow. */
    function flushCursor<U extends Updated<M, ET, S>>(uows: Stream<U>): Stream<U> {
      const { cursorKeyFn = defaultCursorKey } = rule;
      return faultyStep(commonSteps(uows, { compact: { group: cursorKeyFn, sort: () => 0 } }), parallel, async (last) => {
        const request = rule.toCursorUpdateRequest?.(last);
        const cursorUpdateResponse = request ? await connector.update(request) : undefined;
        const { batch, ...rest } = last as typeof last & { batch: U[] };
        return batch.map((u) => (u === batch.at(-1) ? { ...rest, cursorUpdateRequest: request, cursorUpdateResponse } : u));
      }).flatMap((us) => us as U[]);
    }
  };
}

function defaultCursorKey(uow: Uow): string {
  const item = (uow.event.raw?.new ?? {}) as { pk?: unknown; sk?: unknown };
  return `pk:${String(item.pk)}|sk:${String(item.sk)}`;
}
