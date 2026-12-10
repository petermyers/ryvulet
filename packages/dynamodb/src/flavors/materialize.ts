import type { Stream } from 'strop';
import {
  commonSteps,
  faultyStep,
  onEvents,
  parallelOf,
  toRule,
  type BaseRule,
  type Compacted,
  type CommonSteps,
  type EventEnvelope,
  type EventMap,
  type EventTypeMatcher,
  type Matched,
  type Rule,
  type Stepped,
  type Uow,
} from '@ryvulet/core';
import type { UpdateRequest } from '../requests.ts';
import { updateDynamoDB, type DynamoDBSinkOptions } from '../sinks.ts';

/** A {@link materialize} rule. */
export interface MaterializeRule<M extends EventMap, ET extends EventTypeMatcher<M>, S = never>
  extends BaseRule<M, ET>,
    CommonSteps<Uow<Matched<M, ET>>, S>,
    Omit<DynamoDBSinkOptions, 'parallel'> {
  /** The update to apply for an event (may be async). */
  toUpdateRequest: (uow: Stepped<Compacted<Uow<Matched<M, ET>>>, S>) => UpdateRequest | Promise<UpdateRequest>;
  /** Applied instead when the update's condition fails (e.g. the stored item is newer). */
  toFallbackUpdateRequest?: (uow: Stepped<Compacted<Uow<Matched<M, ET>>>, S>) => UpdateRequest | Promise<UpdateRequest>;
}

/** Materialized view: turn each matching event into a DynamoDB update. */
export function materialize<M extends EventMap>(): <const ET extends EventTypeMatcher<M>, S = never>(
  rule: MaterializeRule<M, ET, S>,
) => Rule {
  return (rule) => {
    const parallel = parallelOf(rule);
    const update = updateDynamoDB(rule);
    return toRule('materialize', rule, (uows: Stream<Uow<EventEnvelope>>) =>
      faultyStep(commonSteps(onEvents(uows, rule), rule), parallel, async (u) => ({
        ...u,
        updateRequest: await rule.toUpdateRequest(u),
        fallbackUpdateRequest: await rule.toFallbackUpdateRequest?.(u),
      })).through(update),
    );
  };
}
