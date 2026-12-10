import type { Stream } from 'strop';
import {
  commonSteps,
  faultyStep,
  onEvents,
  parallelOf,
  publisherFor,
  toRule,
  type BaseRule,
  type Compacted,
  type CompactOptions,
  type Event,
  type EventEnvelope,
  type EventMap,
  type EventType,
  type EventTypeMatcher,
  type Matched,
  type Publisher,
  type Rule,
  type Uow,
} from '@ryvulet/core';
import { queryAllDynamoDB, type DynamoDBQueryOptions } from '../queries.ts';
import type { QueryRequest } from '../requests.ts';
import { ALL_TYPES, insertedItem, normalize, type CollectedMeta, type CorrelationItem } from './collected.ts';

type In<M extends EventMap, ET> = Compacted<Uow<Matched<M, ET>> & { readonly meta: CollectedMeta }>;
type Correlated<M extends EventMap, ET> = In<M, ET> & { readonly correlated: ReadonlyArray<Event<M>> };
type Evaluated<M extends EventMap, ET> = In<M, ET> & { readonly triggers: ReadonlyArray<EventEnvelope> };

/** The envelope `evaluate` fills in for a higher-order event. */
export interface EmitTemplate {
  /** `<id of the collected event>.<rule id>`: add a suffix when emitting several. */
  id: string;
  timestamp: number;
  partitionKey: string | undefined;
  tags: Record<string, string>;
  triggers: Array<Pick<EventEnvelope, 'id' | 'type' | 'timestamp'>>;
}

/** An {@link evaluate} rule. */
export interface EvaluateRule<M extends EventMap, ET extends EventTypeMatcher<M>>
  extends Omit<BaseRule<M, ET>, 'filters'>,
    Omit<DynamoDBQueryOptions, 'parallel'> {
  filters?: ReadonlyArray<(uow: In<M, ET>) => boolean>;
  /** Publishes the higher-order events (default: the one set with `setDefaultPublish`). */
  publish?: Publisher;
  /** Process only the latest event per group in a batch. */
  compact?: true | CompactOptions<In<M, ET>>;
  /** Only evaluate correlations stored with this suffix (and only those without one, if unset). */
  correlationKeySuffix?: string;
  /**
   * Evaluate the event together with the events correlated with it (queried for you). `true`
   * emits with the event as the trigger; events (one or more) emit with them as the triggers;
   * `false`, `undefined` or `[]` emit nothing. Without an expression, every event emits.
   */
  expression?: (uow: Correlated<M, ET>) => boolean | Event<M> | ReadonlyArray<Event<M>> | undefined;
  /**
   * The higher-order event(s): an event type (the trigger's payload, with the template's
   * envelope), or a function of the uow and the template.
   */
  emit:
    | EventType<M>
    | ((uow: Evaluated<M, ET>, template: EmitTemplate) => Event<M> | ReadonlyArray<Event<M>> | Promise<Event<M> | ReadonlyArray<Event<M>>>);
  /** The index to query collected events by correlation key (default `DataIndex`). */
  index?: string;
}

/**
 * Evaluate collected (and correlated) events and emit higher-order events. Runs in the
 * trigger function on the micro event store's stream.
 */
export function evaluate<M extends EventMap>(): <const ET extends EventTypeMatcher<M>>(rule: EvaluateRule<M, ET>) => Rule {
  return <const ET extends EventTypeMatcher<M>>(rule: EvaluateRule<M, ET>) => {
    const parallel = parallelOf(rule);
    const query = queryAllDynamoDB(rule);
    const filters = rule.filters ?? [];

    const evaluated = (uows: Stream<In<M, ET>>): Stream<Evaluated<M, ET>> => {
      const { expression } = rule;
      if (!expression) return uows.map((u) => ({ ...u, triggers: [u.event] }));
      const queried = faultyStep(uows.filter(onSuffix), parallel, (u) => ({ ...u, queryRequest: toQueryRequest(u) })).through(query);
      return faultyStep(queried, parallel, (u) => {
        // Always queried: toQueryRequest always makes a request.
        const correlated = u.queryResponse!.map((item) => item['event'] as Event<M>);
        const result = expression({ ...u, correlated });
        const emits = Array.isArray(result) ? result.length > 0 : Boolean(result);
        const triggers: ReadonlyArray<EventEnvelope> =
          typeof result === 'boolean' || result === undefined ? [u.event] : Array.isArray(result) ? result : [result as Event<M>];
        return emits ? [{ ...u, correlated, triggers }] : [];
      }).flatMap((us) => us);
    };

    function onSuffix(u: In<M, ET>): boolean {
      return rule.correlationKeySuffix ? u.meta.suffix === rule.correlationKeySuffix : !u.meta.suffix;
    }

    function toQueryRequest(u: In<M, ET>): QueryRequest {
      return u.meta.correlation
        ? {
            KeyConditionExpression: '#pk = :pk',
            ExpressionAttributeNames: { '#pk': 'pk' },
            ExpressionAttributeValues: { ':pk': u.meta.pk },
            ConsistentRead: true,
          }
        : {
            IndexName: rule.index ?? 'DataIndex',
            KeyConditionExpression: '#data = :data',
            ExpressionAttributeNames: { '#data': 'data' },
            ExpressionAttributeValues: { ':data': u.meta.data },
          };
    }

    function template(u: Evaluated<M, ET>): EmitTemplate {
      const last = u.triggers.at(-1)!; // never empty: evaluated emits only with triggers
      const tags: Record<string, string> = Object.assign({}, ...u.triggers.map((t) => t.tags ?? {}));
      delete tags['region'];
      delete tags['source'];
      const key = u.meta.correlationKey;
      return {
        id: `${u.meta.id}.${rule.id}`,
        timestamp: last.timestamp,
        partitionKey: rule.correlationKeySuffix ? key?.replace(`.${rule.correlationKeySuffix}`, '') : key,
        tags,
        triggers: u.triggers.map(({ id, type, timestamp }) => ({ id, type, timestamp })),
      };
    }

    return toRule('evaluate', rule, (uows: Stream<Uow<EventEnvelope>>) => {
      const collected = uows.flatMap((uow) => {
        const item = insertedItem(uow.event, true);
        return item ? [normalize(uow, item as CorrelationItem)] : [];
      });
      const events = (onEvents(collected, { ...rule, filters: [] }) as Stream<In<M, ET>>).filter((u) => filters.every((f) => f(u)));
      const emitted = faultyStep(evaluated(commonSteps(events, { compact: rule.compact })), parallel, async (u) => {
        const t = template(u);
        const { emit } = rule;
        const result = typeof emit === 'string' ? ({ ...u.event, ...t, type: emit } as unknown as Event<M>) : await emit(u, t);
        return (Array.isArray(result) ? result : [result as Event<M>]).map((e) => ({ ...u, emit: e }));
      }).flatMap((us) => us);
      return publisherFor(rule.publish, `evaluate rule ${rule.id}`)(emitted);
    }, ALL_TYPES);
  };
}
