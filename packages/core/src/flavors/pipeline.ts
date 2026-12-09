import type { Stream } from 'strop';
import type { EventEnvelope, EventMap, EventTypeMatcher, Matched } from '../events.ts';
import { toRule, type BaseRule, type Rule } from '../rules.ts';
import { onEvents } from '../steps.ts';
import type { RecordUow, Uow } from '../uow.ts';

/** A {@link pipeline} rule over typed events. */
export interface EventPipelineRule<M extends EventMap, ET extends EventTypeMatcher<M>> extends Omit<BaseRule<M, ET>, 'parallel'> {
  /** The pipeline, given only the rule's events (after `filters`), typed. */
  pipeline: (uows: Stream<Uow<Matched<M, ET>>>) => Stream<Uow<Matched<M, ET>>>;
}

/** A {@link pipeline} rule over the records of a record-only source. */
export interface RecordPipelineRule<R> {
  /** Unique id; also the pipeline's name in fault events. */
  id: string;
  /** The pipeline, given every record. */
  pipeline: (uows: Stream<RecordUow<R>>) => Stream<RecordUow<R>>;
}

/**
 * A rule for a hand-written pipeline, for work no flavor does. Throw (or use `faulty`) to
 * fault a uow, as flavors do.
 *
 * Over typed events, from a factory typed with the service's events (the pipeline gets
 * only the rule's events):
 *
 * ```ts
 * const custom = pipeline<Events>();
 * custom({ id: 'p1', eventType: 'thing-submitted', pipeline: (uows) => uows.tap((u) => log(u.event.thing)) });
 * ```
 *
 * Over the records of a record-only source (`fromSqs`, `fromSns`, `fromS3`):
 *
 * ```ts
 * handler(fromSqs, [pipeline({ id: 'p2', pipeline: (uows) => uows.map(async (u) => ({ ...u, done: await work(u.record.body) })) })]);
 * ```
 */
export function pipeline<M extends EventMap>(): <const ET extends EventTypeMatcher<M>>(rule: EventPipelineRule<M, ET>) => Rule;
export function pipeline<R>(rule: RecordPipelineRule<R>): Rule<RecordUow<R>>;
export function pipeline<R>(
  rule?: RecordPipelineRule<R>,
): Rule<RecordUow<R>> | (<M extends EventMap, ET extends EventTypeMatcher<M>>(rule: EventPipelineRule<M, ET>) => Rule) {
  if (rule) return { id: rule.id, flavor: 'pipeline', handles: () => true, pipeline: rule.pipeline };
  return <M extends EventMap, ET extends EventTypeMatcher<M>>(r: EventPipelineRule<M, ET>) =>
    toRule('pipeline', r, (uows: Stream<Uow<EventEnvelope>>) => r.pipeline(onEvents(uows, r)));
}
