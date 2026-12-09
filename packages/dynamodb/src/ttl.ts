/** The DynamoDB TTL (epoch seconds) `days` after `start` (epoch ms). */
export function ttl(start: number, days: number): number {
  return Math.floor(start / 1000) + 60 * 60 * 24 * days;
}

/** A rule's `ttl`: days after the event, or a function of the uow returning the TTL itself. */
export type TtlOption<U> = number | ((uow: U) => number);

/** The TTL for `uow` (default: env `TTL` days, else 33). */
export function ttlOf<U extends { readonly event: { readonly timestamp: number } }>(option: TtlOption<U> | undefined, uow: U): number {
  if (typeof option === 'function') return option(uow);
  return ttl(uow.event.timestamp, option ?? (Number(process.env['TTL']) || 33));
}
