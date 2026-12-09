import type { ClaimCheck, ClaimCheckEvent, EventEnvelope } from '../src/index.ts';

/** A claim check that keeps events in memory. */
export function memoryClaimCheck(): ClaimCheck & { stored: Map<string, EventEnvelope> } {
  const stored = new Map<string, EventEnvelope>();
  return {
    stored,
    async store(event) {
      stored.set(event.id, event);
      return { id: event.id, type: event.type, timestamp: event.timestamp, s3: { bucket: 'mem', key: event.id } };
    },
    async redeem(event: ClaimCheckEvent) {
      const found = stored.get(event.s3.key);
      if (!found) throw new Error(`no ${event.s3.key}`);
      return found;
    },
  };
}
