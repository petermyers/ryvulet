import type { Stream } from 'strop';

/** At most `rate.num` uows per `rate.ms`, if a rate is given. */
export interface RateOptions {
  rate?: { num: number; ms: number };
}

/** `uows` at most `options.rate.num` per `options.rate.ms`, or unchanged without a rate. */
export function ratelimited<U>(uows: Stream<U>, options: RateOptions): Stream<U> {
  return options.rate ? uows.ratelimit(options.rate.num, options.rate.ms) : uows;
}
