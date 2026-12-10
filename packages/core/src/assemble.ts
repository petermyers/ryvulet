import { strop, type Stream } from 'strop';
import { Fault, limitFaultSize, toFaultEvent, type FaultEvent } from './faults.ts';
import type { EventEnvelope } from './events.ts';
import { resolveOptions, type Options } from './options.ts';
import { validateEvents } from './schema.ts';
import type { Rule } from './rules.ts';
import type { RuleUow, SourceRecord } from './uow.ts';

/**
 * Run every rule over the uows from `head`, and return the combined output.
 *
 * - Each rule gets every uow (as its own shallow copy, with `pipeline` set to the rule's
 *   id) and picks the events it handles. The source is read at the pace of the slowest rule.
 * - A {@link Fault} drops that uow, and is published as a fault event once everything
 *   else is done. Any other error, or a fault that `options.retryable` matches, fails the
 *   stream, so the invocation fails and the batch is retried.
 * - `options.enabledPipelines` / `disabledPipelines` (or the env vars) choose the rules.
 * - `options.schemas` validates events first: one that doesn't match its schema is a fault.
 * - Events no rule handles are dropped before fan-out.
 */
export function assemble<S extends SourceRecord>(head: Stream<S>, rules: readonly Rule<RuleUow<S>>[], options: Options = {}): Stream<RuleUow<S>> {
  const opt = resolveOptions(options);
  const active = rules.filter(
    (rule) =>
      !opt.disabledPipelines.includes(rule.id) &&
      (opt.enabledPipelines.length === 0 || opt.enabledPipelines.includes(rule.id)),
  );
  if (active.length === 0) {
    head.destroy();
    return strop<RuleUow<S>>([]);
  }

  const faults: FaultEvent[] = [];
  const collect = (fault: Fault): undefined => {
    const cause = fault.cause ?? fault;
    if (opt.retryable(cause)) throw cause; // fail the invocation instead
    faults.push(toFaultEvent(fault));
    return undefined;
  };

  const source = (opt.schemas ? validateEvents(head, opt.schemas) : head)
    .catch(Fault, collect) // faults while decoding or validating the input
    .filter((uow) => !isEventUow(uow) || active.some((rule) => rule.handles(uow.event.type))); // events no rule wants
  const lines = active.map((rule) =>
    source
      .fork()
      .map((uow) => ({ ...uow, pipeline: rule.id }) as RuleUow<S>)
      .through(rule.pipeline),
  );

  const results = strop(lines).merge().catch(Fault, collect);
  // Publish the faults last, once every pipeline has finished.
  return results.concat(
    strop<RuleUow<S>>((ctl) => {
      if (faults.length === 0) return ctl.end();
      if (!opt.publish) {
        return ctl.error(new Error(`${faults.length} fault(s) but no publisher: give the handler a publish option, or call setDefaultPublish`));
      }
      const events = faults.splice(0).map((fault) => ({ emit: limitFaultSize(fault, opt) }));
      const published = opt
        .publish(strop(events))
        // A fault while publishing faults is not handled: fail the invocation.
        .catch(Fault, (fault) => {
          throw fault.cause ?? fault;
        })
        .filter((): boolean => false); // the published faults are not part of the output
      ctl.next(published as unknown as Stream<RuleUow<S>>);
    }),
  );
}

function isEventUow(uow: SourceRecord): uow is SourceRecord & { readonly event: EventEnvelope } {
  return typeof (uow as { event?: { type?: unknown } }).event?.type === 'string';
}
