import type { Stream } from 'strop';
import { matchesEventType, type EventEnvelope, type EventMap, type EventTypeMatcher, type Matched } from './events.ts';
import type { Uow } from './uow.ts';

/** The fields every rule has, whatever its flavor. */
export interface BaseRule<M extends EventMap, ET extends EventTypeMatcher<M>> {
  /** Unique id; also the pipeline's name in logs, metrics and fault events. */
  id: string;
  /** Which events this rule handles. */
  eventType: ET;
  /** Extra conditions on the (typed) uow; all must hold. */
  filters?: ReadonlyArray<(uow: Uow<Matched<M, ET>>) => boolean>;
  /** Concurrent requests per pipeline (default: env PARALLEL, else 4). */
  parallel?: number;
}

/**
 * A rule, ready to run: built by a flavor (`materialize({...})`) or {@link pipeline}.
 * `assemble` gives it every uow; the pipeline itself filters on event type. `U` is the uow
 * type: event uows by default, or {@link RecordUow}s for record-only sources.
 */
export interface Rule<U = Uow<EventEnvelope>> {
  readonly id: string;
  readonly flavor: string;
  /** For prefiltering: does this rule want events of this type? (Record rules: always.) */
  handles(type: string): boolean;
  readonly pipeline: (uows: Stream<U>) => Stream<U>;
}

/**
 * The {@link Rule} for a flavor's pipeline. `handles` defaults to matching the rule's
 * `eventType`; a flavor that unwraps events (e.g. collected events) passes its own.
 */
export function toRule(
  flavor: string,
  rule: { readonly id: string; readonly eventType: unknown },
  pipeline: Rule['pipeline'],
  handles: Rule['handles'] = (type) => matchesEventType(rule.eventType as EventTypeMatcher<EventMap>, type),
): Rule {
  return { id: rule.id, flavor, handles, pipeline };
}
