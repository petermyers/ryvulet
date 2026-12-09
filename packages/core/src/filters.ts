import type { EventEnvelope } from './events.ts';

type Latchable = { readonly event: Pick<EventEnvelope, 'raw'> };

/**
 * For change events: drop changes a listener made (it sets `latched: true` on the item), so
 * a trigger doesn't emit events in reaction to them. Commands set `latched: null`. Events
 * that are not change events pass.
 */
export function outLatched(uow: Latchable): boolean {
  const raw = uow.event.raw as { new?: { latched?: unknown }; old?: { latched?: unknown } } | undefined;
  if (!raw || (!raw.new && !raw.old)) return true;
  return raw.new ? !raw.new.latched : !raw.old?.latched;
}

/** Drop events this service emitted itself (its `source` tag is env `PROJECT` / `SERVERLESS_PROJECT`). */
export function outSourceIsSelf(uow: { readonly event: Pick<EventEnvelope, 'tags'> }): boolean {
  const self = process.env['PROJECT'] ?? process.env['SERVERLESS_PROJECT'];
  return uow.event.tags?.['source'] !== self;
}
