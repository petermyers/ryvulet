import { skipTag } from './decode.ts';
import type { EventEnvelope } from './events.ts';

/** Tags describing where an event was published from (all `'undefined'` when unknown). */
export function envTags(pipeline: string | undefined): Record<string, string> {
  const env = process.env;
  return {
    account: env['ACCOUNT_NAME'] ?? 'undefined',
    region: env['AWS_REGION'] ?? 'undefined',
    stage: env['STAGE'] ?? env['SERVERLESS_STAGE'] ?? 'undefined',
    source: env['SERVICE'] ?? env['PROJECT'] ?? env['SERVERLESS_PROJECT'] ?? 'undefined',
    functionname: env['AWS_LAMBDA_FUNCTION_NAME'] ?? 'undefined',
    pipeline: pipeline ?? 'undefined',
  };
}

/** `event` with the standard tags added; the event's own tags win. */
export function adornStandardTags<E extends EventEnvelope>(event: E, pipeline: string | undefined): E {
  return { ...event, tags: { ...envTags(pipeline), ...skipTag(), ...event.tags } };
}
