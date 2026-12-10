import { strop, type Stream } from 'strop';
import { matchesEventType, type EventEnvelope, type EventMap, type EventTypeMatcher, type Matched } from './events.ts';
import { faulty } from './faults.ts';
import type { BaseRule } from './rules.ts';
import type { FaultUow, Uow } from './uow.ts';

/** Combine each group's uows into the latest one, which carries the group as `batch`. */
export interface CompactOptions<U> {
  /** Group key (default: the event's partitionKey). */
  group?: (uow: U) => string;
  /** Order within a group; the last one is kept (default: by event timestamp). */
  sort?: (a: U, b: U) => number;
}

/** What `splitOn` adds: one uow per element. */
export interface SplitFields<S> {
  readonly split: S;
  readonly splitOnTotal: number;
  readonly splitOnItemNumber: number;
}

/** The rule fields for the common first steps of a flavor. */
export interface CommonSteps<U, S> {
  /** Process only the latest event per group (e.g. per partition key) in a batch. */
  compact?: true | CompactOptions<U>;
  /** Fan each uow out into one per element (available to later steps as `uow.split`). */
  splitOn?: (uow: U) => readonly S[];
}

/** What `compact` adds to the uow it keeps: its whole group, oldest first. */
export interface CompactFields<U> {
  /** The uows grouped with this one, oldest first (this one last). Set only when the rule compacts. */
  readonly batch?: readonly U[];
}

/** A uow as a rule that can `compact` sees it. */
export type Compacted<U> = U & CompactFields<U>;

/** The uow type after the common steps: with `split` when the rule splits. */
export type Stepped<U, S> = [S] extends [never] ? U : U & SplitFields<S>;

/** The event-type filter and user filters, narrowing the uow to the rule's events. */
export function onEvents<M extends EventMap, ET extends EventTypeMatcher<M>>(
  uows: Stream<Uow<EventEnvelope>>,
  rule: BaseRule<M, ET>,
): Stream<Uow<Matched<M, ET>>> {
  const matcher = rule.eventType as EventTypeMatcher<EventMap>;
  const filters = rule.filters ?? [];
  return uows
    .filter((uow) => matchesEventType(matcher, uow.event.type))
    .map((uow) => uow as unknown as Uow<Matched<M, ET>>)
    .filter((uow) => filters.every((f) => f(uow)));
}

/** `compact`, then `splitOn`, as the rule asks. */
export function commonSteps<U extends Uow, S>(uows: Stream<U>, rule: CommonSteps<U, S>): Stream<Stepped<Compacted<U>, S>> {
  let out: Stream<Compacted<U>> = uows;
  if (rule.compact) {
    const { group = (u: U) => u.event.partitionKey ?? u.event.id, sort = (a: U, b: U) => a.event.timestamp - b.event.timestamp } =
      rule.compact === true ? {} : rule.compact;
    out = out
      .collect()
      .flatMap((all) => {
        const groups = Map.groupBy(all, group);
        return [...groups.values()].map((batch) => {
          const sorted = batch.toSorted(sort);
          return { ...(sorted.at(-1) as U), batch: sorted };
        });
      });
  }
  const { splitOn } = rule;
  if (!splitOn) return out as Stream<Stepped<Compacted<U>, S>>;
  return out.flatMap((uow) =>
    strop(
      faulty(uow, (u) => {
        const values = splitOn(u);
        return values.map((split, i) => ({ ...u, split, splitOnTotal: values.length, splitOnItemNumber: i + 1 }));
      }),
    ).flatMap((items) => items),
  ) as Stream<Stepped<Compacted<U>, S>>;
}

/** `f` on each uow, `parallel` at a time, in order; a failure is a {@link Fault} for that uow. */
export function faultyStep<U extends FaultUow, R>(uows: Stream<U>, parallel: number, f: (uow: U) => R | Promise<R>): Stream<R> {
  return uows.map((uow) => faulty(uow, f)).parallel(parallel);
}

/**
 * A step that sends each uow's `uow[requestField]` (uows without one pass through) and adds
 * the result as `uow[responseField]`, `parallel` at a time, in order. A failure is a
 * {@link Fault} for that uow. Most sinks and queries are one of these.
 */
export function requestStep<In extends string, Out extends string, Q, R>(
  requestField: In,
  responseField: Out,
  send: (request: Q) => Promise<R>,
  parallel: number,
): <U extends { readonly [K in In]?: Q | undefined } & FaultUow>(uows: Stream<U>) => Stream<U & { readonly [K in Out]?: R }> {
  return <U extends { readonly [K in In]?: Q | undefined } & FaultUow>(uows: Stream<U>) =>
    faultyStep(uows, parallel, async (uow): Promise<U & { readonly [K in Out]?: R }> => {
      const request = uow[requestField] as Q | undefined;
      // An absent optional field is valid for `Out`, which TypeScript can't see for a generic `U`.
      return (request === undefined ? uow : { ...uow, [responseField]: await send(request) }) as U & { readonly [K in Out]?: R };
    });
}

/** The parallelism for a rule (default: env `PARALLEL`, else 4). */
export function parallelOf(rule: { parallel?: number | undefined }): number {
  return rule.parallel ?? (Number(process.env['PARALLEL']) || 4);
}
