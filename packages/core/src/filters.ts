import type { EventEnvelope } from './events.ts';

type Latchable = { readonly event: Pick<EventEnvelope, 'raw'> };

/**
 * For change events: drop changes to items written with `latched: true`. A writer sets it
 * when its change must not be published again: e.g. a listener saving a copy of another
 * service's data, which would otherwise echo that data back. Writes that should be
 * published (by a listener or a command) leave it unset, or clear it with `latched: null`.
 * Events that are not change events pass.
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
