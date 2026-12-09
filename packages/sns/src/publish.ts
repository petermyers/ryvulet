import type { PublishCommandOutput } from '@aws-sdk/client-sns';
import type { Stream } from 'strop';
import { faulty, ratelimited, type FaultUow, type RateOptions } from '@ryvulet/core';
import { SnsConnector, type PublishRequest, type SnsConnectorOptions } from './connector.ts';

/** Options for {@link publishToSns}. */
export interface PublishToSnsOptions extends SnsConnectorOptions, RateOptions {
  /** Concurrent requests (default: env `SNS_PARALLEL`, `PARALLEL`, else 8). */
  parallel?: number;
}

/** What `publishToSns` reads from a uow: the message to publish, if any. */
export interface SnsMessageUow {
  readonly message?: PublishRequest | undefined;
}

/**
 * Publish each uow's `message` to a topic, adding `publishResponse`. Uows without a
 * message pass through. A failure is a fault for its uow.
 */
export function publishToSns(
  options: PublishToSnsOptions = {},
): <U extends SnsMessageUow & FaultUow>(uows: Stream<U>) => Stream<U & { publishResponse?: PublishCommandOutput }> {
  const parallel = options.parallel ?? (Number(process.env['SNS_PARALLEL']) || Number(process.env['PARALLEL']) || 8);
  const connector = new SnsConnector(options);
  return (uows) =>
    ratelimited(uows, options)
      .map((uow) => faulty(uow, async (u) => (u.message ? { ...u, publishResponse: await connector.publish(u.message) } : u)))
      .parallel(parallel);
}
