import type { Stream } from 'strop';
import type { EventEnvelope } from './events.ts';
import type { PublishUow } from './options.ts';
import { faultyStep } from './steps.ts';
import type { SourceUow } from './uow.ts';

/** Where a claim-checked event is stored. */
export interface ClaimCheckPointer {
  bucket: string;
  key: string;
}

/** The small event published in place of one too large to publish: its envelope and where it is. */
export type ClaimCheckEvent = Pick<EventEnvelope, 'id' | 'type' | 'partitionKey' | 'timestamp' | 'tags'> & {
  s3: ClaimCheckPointer;
};

/**
 * The claim-check pattern: an event too large for the bus is stored, and a pointer to it is
 * published instead; receivers fetch it back. Implemented by `s3ClaimCheck()` in `@ryvulet/s3`,
 * and passed to the publishers and sources that should use it.
 */
export interface ClaimCheck {
  /** Store `event`, and return the event to publish in its place. */
  store(event: EventEnvelope): Promise<ClaimCheckEvent>;
  /** The stored event a claim-check event points to. */
  redeem(event: ClaimCheckEvent): Promise<EventEnvelope>;
}

/** Whether `event` is a claim-check event (it has an `s3` pointer). */
export function isClaimCheckEvent(event: EventEnvelope): event is EventEnvelope & ClaimCheckEvent {
  const s3 = (event as { s3?: Partial<ClaimCheckPointer> }).s3;
  return typeof s3?.bucket === 'string' && typeof s3.key === 'string';
}

/**
 * For publishers: store each uow's `emit` that is too large to publish, replacing it with
 * the claim-check event (then `rebuild` redoes the uow's request entry). Without a claim
 * check, uows pass unchanged.
 */
export function storeClaimChecks<U extends PublishUow>(
  uows: Stream<U>,
  options: { claimCheck?: ClaimCheck | undefined; tooLarge: (uow: U) => boolean; rebuild: (uow: U) => U; parallel: number },
): Stream<U> {
  const { claimCheck } = options;
  if (!claimCheck) return uows;
  return faultyStep(uows, options.parallel, async (uow) =>
    uow.emit && options.tooLarge(uow) ? options.rebuild({ ...uow, emit: await claimCheck.store(uow.emit) }) : uow,
  );
}

/**
 * For sources: replace each claim-check event with the event it points to. Without a claim
 * check, uows pass unchanged. A failure is a fault for that uow.
 */
export function redeemClaimChecks<U extends SourceUow>(uows: Stream<U>, claimCheck: ClaimCheck | undefined, parallel = 8): Stream<U> {
  if (!claimCheck) return uows;
  return faultyStep(uows, parallel, async (uow) =>
    isClaimCheckEvent(uow.event) ? { ...uow, event: await claimCheck.redeem(uow.event) } : uow,
  );
}

/** Options for sources that can receive claim-check events. */
export interface SourceOptions {
  /** Fetch claim-checked events (e.g. `s3ClaimCheck()`); without it, they are passed on as they are. */
  claimCheck?: ClaimCheck;
}
