import type { EventMap } from '../events.ts';
import { materialize } from './materialize.ts';

/**
 * The flavors, typed for a service's events:
 *
 * ```ts
 * const { materialize } = flavors<Events>();
 * ```
 */
export function flavors<M extends EventMap>(): { materialize: ReturnType<typeof materialize<M>> } {
  return { materialize: materialize<M>() };
}
