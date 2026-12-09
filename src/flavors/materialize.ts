import type { Stream } from 'strop';
import { matchesEventType, type EventEnvelope, type EventMap, type EventTypeMatcher, type Matched } from '../events.ts';
import { faulty } from '../faults.ts';
import type { BaseRule, Rule } from '../rules.ts';
import type { Uow } from '../uow.ts';

/** A DynamoDB UpdateItem request (the document-client shape). */
export interface UpdateRequest {
  Key: Record<string, unknown>;
  UpdateExpression: string;
  ExpressionAttributeNames?: Record<string, string>;
  ExpressionAttributeValues?: Record<string, unknown>;
  ConditionExpression?: string;
}

/** Writes an update request; the DynamoDB connector by default. */
export type Updater = (request: UpdateRequest, tableName: string | undefined) => Promise<unknown>;

export interface MaterializeRule<M extends EventMap, ET extends EventTypeMatcher<M>> extends BaseRule<M, ET> {
  /** The update to apply for an event (may be async). */
  toUpdateRequest: (uow: Uow<Matched<M, ET>>) => UpdateRequest | Promise<UpdateRequest>;
  /** Table to write to (default: env ENTITY_TABLE_NAME / EVENT_TABLE_NAME). */
  tableName?: string;
  /** Override the DynamoDB write (tests, custom clients). */
  update?: Updater;
}

/** Materialized view: turn each matching event into a DynamoDB update. */
export function materialize<M extends EventMap>(): <const ET extends EventTypeMatcher<M>>(
  rule: MaterializeRule<M, ET>,
) => Rule {
  return (rule) => {
    const parallel = rule.parallel ?? (Number(process.env.PARALLEL) || 4);
    const update: Updater =
      rule.update ??
      (() => Promise.reject(new Error('materialize: no DynamoDB connector yet (pass `update`)')));
    type In = Uow<Matched<M, typeof rule.eventType>>;
    return {
      id: rule.id,
      flavor: 'materialize',
      handles: (type) => matchesEventType(rule.eventType as EventTypeMatcher<EventMap>, type),
      pipeline: (uows: Stream<Uow<EventEnvelope>>) =>
        uows
          .filter((uow) => matchesEventType(rule.eventType as EventTypeMatcher<EventMap>, uow.event.type))
          .map((uow) => uow as unknown as In) // narrowed by the event type check above
          .filter((uow) => (rule.filters ?? []).every((f) => f(uow)))
          .map((uow) => faulty(uow, async (u) => ({ ...u, updateRequest: await rule.toUpdateRequest(u) })))
          .parallel(parallel)
          .map((uow) => faulty(uow, async (u) => ({ ...u, updateResponse: await update(u.updateRequest, rule.tableName) })))
          .parallel(parallel),
    };
  };
}
