import type { Stream } from 'strop';
import type { UpdateRequest } from '../aws/dynamodb-types.ts';
import { matchesEventType, type EventEnvelope, type EventMap, type EventTypeMatcher, type Matched } from '../events.ts';
import { faulty } from '../faults.ts';
import type { BaseRule, Rule } from '../rules.ts';
import { updateDynamoDB, type DynamoDBSinkOptions } from '../sinks/dynamodb.ts';
import type { Uow } from '../uow.ts';
import { commonSteps, onEvents, parallelOf, type CommonSteps, type Stepped } from './steps.ts';

export interface MaterializeRule<M extends EventMap, ET extends EventTypeMatcher<M>, S = never>
  extends BaseRule<M, ET>,
    CommonSteps<Uow<Matched<M, ET>>, S>,
    Omit<DynamoDBSinkOptions, 'parallel'> {
  /** The update to apply for an event (may be async). */
  toUpdateRequest: (uow: Stepped<Uow<Matched<M, ET>>, S>) => UpdateRequest | Promise<UpdateRequest>;
  /** Applied instead when the update's condition fails (e.g. the stored item is newer). */
  toFallbackUpdateRequest?: (uow: Stepped<Uow<Matched<M, ET>>, S>) => UpdateRequest | Promise<UpdateRequest>;
}

/** Materialized view: turn each matching event into a DynamoDB update. */
export function materialize<M extends EventMap>(): <const ET extends EventTypeMatcher<M>, S = never>(
  rule: MaterializeRule<M, ET, S>,
) => Rule {
  return (rule) => {
    const parallel = parallelOf(rule);
    const update = updateDynamoDB(rule);
    return {
      id: rule.id,
      flavor: 'materialize',
      handles: (type) => matchesEventType(rule.eventType as EventTypeMatcher<EventMap>, type),
      pipeline: (uows: Stream<Uow<EventEnvelope>>) =>
        commonSteps(onEvents(uows, rule), rule)
          .map((uow) =>
            faulty(uow, async (u) => ({
              ...u,
              updateRequest: await rule.toUpdateRequest(u),
              fallbackUpdateRequest: rule.toFallbackUpdateRequest ? await rule.toFallbackUpdateRequest(u) : undefined,
            })),
          )
          .parallel(parallel)
          .through(update),
    };
  };
}
