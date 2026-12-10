import type { Stream } from 'strop';
import type { EventEnvelope, EventMap, EventTypeMatcher, Matched } from '../events.ts';
import { outLatched } from '../filters.ts';
import { toRule, type BaseRule, type Rule } from '../rules.ts';
import { commonSteps, faultyStep, onEvents, parallelOf, type Compacted, type CompactOptions } from '../steps.ts';
import type { Uow } from '../uow.ts';

/**
 * Sends each uow's `message`, e.g. `sendToSqs()` from `@ryvulet/sqs` or `publishToSns()`
 * from `@ryvulet/sns`.
 */
export type Sender<Msg> = <U extends { readonly message?: Msg | undefined } & Partial<Uow>>(uows: Stream<U>) => Stream<U>;

/** The message type a sender takes (from its uow constraint). */
export type MessageOf<S> = S extends (uows: Stream<infer U>) => unknown
  ? U extends { readonly message?: infer Msg }
    ? NonNullable<Msg>
    : never
  : never;

type In<M extends EventMap, ET> = Compacted<Uow<Matched<M, ET>>>;

/** A {@link sendMessages} rule; its messages are typed by its sender. */
export interface SendMessagesRule<M extends EventMap, ET extends EventTypeMatcher<M>, S extends Sender<never>> extends BaseRule<M, ET> {
  /** Process only the latest event per group in a batch. */
  compact?: true | CompactOptions<In<M, ET>>;
  /** The message for an event, if any (may look things up: it can be async). */
  toMessage: (uow: In<M, ET>) => MessageOf<S> | undefined | Promise<MessageOf<S> | undefined>;
  /** Sends the messages. */
  send: S;
}

/**
 * Send a message (a notification, a command to another queue, ...) for each event, through
 * the rule's sender. Changes to items written with `latched: true` are skipped (see {@link outLatched}).
 *
 * Unlike aws-lambda-stream's, this has no DynamoDB query steps (core doesn't depend on
 * DynamoDB): look up what a message needs in `toMessage`.
 */
export function sendMessages<M extends EventMap>(): <const ET extends EventTypeMatcher<M>, S extends Sender<never>>(
  rule: SendMessagesRule<M, ET, S>,
) => Rule {
  return <const ET extends EventTypeMatcher<M>, S extends Sender<never>>(rule: SendMessagesRule<M, ET, S>) => {
    const parallel = parallelOf(rule);
    return toRule('sendMessages', rule, (uows: Stream<Uow<EventEnvelope>>) =>
      rule.send(
        faultyStep(commonSteps(onEvents(uows.filter(outLatched), rule), { compact: rule.compact }), parallel, async (u) => ({
          ...u,
          message: await rule.toMessage(u),
        })),
      ),
    );
  };
}
