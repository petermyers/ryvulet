import type { Stream } from 'strop';
import { assemble } from './assemble.ts';
import type { Options } from './options.ts';
import type { Rule } from './rules.ts';
import type { SourceUow } from './uow.ts';

/** Turns a Lambda event into a stream of uows (`fromSqs`, `fromKinesis`, ...). */
export type Source<E> = (event: E) => Stream<SourceUow>;

/**
 * A Lambda handler that runs `rules` over the records of each invocation's event.
 * Resolves once every record is processed and every fault is published; rejects (failing
 * the invocation, so the batch is retried) on an unhandled error.
 *
 * ```ts
 * export const handle = handler(fromSqs, rules, { publish: publishToEventBridge() });
 * ```
 */
export function handler<E>(
  source: Source<E>,
  rules: readonly Rule[],
  options: Options = {},
): (event: E, context?: unknown) => Promise<'Success'> {
  return async (event) => {
    await assemble(source(event), rules, options).done();
    return 'Success';
  };
}
