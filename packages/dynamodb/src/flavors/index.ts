import type { EventMap } from '@ryvulet/core';
import { materialize } from './materialize.ts';

/**
 * The DynamoDB flavors, typed for a service's events:
 *
 * ```ts
 * const { materialize } = dynamodb<Events>();
 * ```
 */
export function dynamodb<M extends EventMap>(): { materialize: ReturnType<typeof materialize<M>> } {
  return { materialize: materialize<M>() };
}
