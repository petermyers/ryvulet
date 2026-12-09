import type { Stream } from 'strop';
import { assemble } from './assemble.ts';
import type { Options } from './options.ts';
import type { Rule } from './rules.ts';
import type { RuleUow, SourceRecord } from './uow.ts';

/** Turns a Lambda event into a stream of uows (`fromSqsEvent`, `fromKinesis`, `fromSqs`, ...). */
export type Source<E, S extends SourceRecord = SourceRecord> = (event: E) => Stream<S>;

/** Options for {@link handler}: the {@link Options} of `assemble`, and what to answer Lambda. */
export interface HandlerOptions<E, R> extends Options {
  /**
   * The handler's result, once the work is done (default `'Success'`). Some triggers need a
   * particular answer: Cognito needs its event back (`respond: (event) => event`).
   */
  respond?: (event: E) => R | Promise<R>;
}

/**
 * A Lambda handler that runs `rules` over the records of each invocation's event.
 * Resolves once every record is processed and every fault is published; rejects (failing
 * the invocation, so the batch is retried) on an unhandled error.
 *
 * ```ts
 * export const handle = handler(fromSqsEvent, rules, { publish: publishToEventBridge() });
 * ```
 */
export function handler<E, S extends SourceRecord>(
  source: Source<E, S>,
  rules: readonly Rule<RuleUow<S>>[],
  options?: Options,
): (event: E, context?: unknown) => Promise<'Success'>;
export function handler<E, S extends SourceRecord, R>(
  source: Source<E, S>,
  rules: readonly Rule<RuleUow<S>>[],
  options: HandlerOptions<E, R> & { respond: (event: E) => R | Promise<R> },
): (event: E, context?: unknown) => Promise<R>;
export function handler<E, S extends SourceRecord, R>(
  source: Source<E, S>,
  rules: readonly Rule<RuleUow<S>>[],
  options: HandlerOptions<E, R> = {},
): (event: E, context?: unknown) => Promise<R | 'Success'> {
  const { respond, ...assembleOptions } = options;
  return async (event) => {
    await assemble(source(event), rules, assembleOptions).done();
    return respond ? respond(event) : 'Success';
  };
}
