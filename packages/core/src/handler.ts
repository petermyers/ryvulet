import type { Stream } from 'strop';
import { assemble } from './assemble.ts';
import type { Options } from './options.ts';
import type { Rule } from './rules.ts';
import type { RuleUow, SourceRecord } from './uow.ts';

/** Turns a Lambda event into a stream of uows (`fromSqsEvent`, `fromKinesis`, `fromSqs`, ...). */
export type Source<E, S extends SourceRecord = SourceRecord> = (event: E) => Stream<S>;

/**
 * A Lambda handler that runs `rules` over the records of each invocation's event.
 * Resolves once every record is processed and every fault is published; rejects (failing
 * the invocation, so the batch is retried) on an unhandled error.
 *
 * ```ts
 * export const handle = handler(fromSqs, rules, { publish: publishToEventBridge() });
 * ```
 */
export function handler<E, S extends SourceRecord>(
  source: Source<E, S>,
  rules: readonly Rule<RuleUow<S>>[],
  options: Options = {},
): (event: E, context?: unknown) => Promise<'Success'> {
  return async (event) => {
    await assemble(source(event), rules, options).done();
    return 'Success';
  };
}
