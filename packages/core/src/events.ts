/**
 * Domain events. A service declares its events as a map from event type to payload,
 * and every rule is typed against it.
 *
 * ```ts
 * type Events = {
 *   'thing-created': { thing: Thing };
 *   'thing-deleted': { thing: Thing };
 * };
 * ```
 */
export type EventMap = Record<string, object>;

/** The fields every event carries, whatever its type. */
export interface EventEnvelope<T extends string = string> {
  id: string;
  type: T;
  partitionKey?: string;
  timestamp: number;
  tags?: Record<string, string>;
  /** For change events: the item's images before and after. */
  raw?: { new?: unknown; old?: unknown };
  /** For higher-order events: the events that triggered this one. */
  triggers?: ReadonlyArray<Pick<EventEnvelope, 'id' | 'type' | 'timestamp'>>;
}

/** The event of type `K` (default: any type in `M`): a union discriminated by `type`. */
export type Event<M extends EventMap, K extends EventType<M> = EventType<M>> = {
  [P in K]: EventEnvelope<P> & M[P];
}[K];

/** The event types a map declares. */
export type EventType<M extends EventMap> = keyof M & string;

/**
 * Which events a rule handles. A type or list of types narrows the rule's events to
 * exactly those; a RegExp or predicate cannot be narrowed, so it gets every event.
 */
export type EventTypeMatcher<M extends EventMap> =
  | EventType<M>
  | readonly EventType<M>[]
  | RegExp
  | ((type: string) => boolean);

/** The events a matcher selects. */
export type Matched<M extends EventMap, ET> = ET extends EventType<M>
  ? Event<M, ET>
  : ET extends readonly (infer K extends EventType<M>)[]
    ? Event<M, K>
    : Event<M>;

/** Whether `type` is selected by `matcher`. */
export function matchesEventType(matcher: EventTypeMatcher<EventMap>, type: string): boolean {
  if (typeof matcher === 'string') return matcher === type;
  if (matcher instanceof RegExp) {
    matcher.lastIndex = 0; // a /g regex is stateful: always test from the start
    return matcher.test(type);
  }
  if (typeof matcher === 'function') return matcher(type);
  return matcher.includes(type);
}

/**
 * An event to emit, before the envelope is filled in: its `type` and payload, with any
 * envelope fields (`id`, `timestamp`, ...) that differ from the defaults the flavor uses.
 */
export type EventDraft<M extends EventMap, K extends EventType<M> = EventType<M>> = {
  [P in K]: Partial<EventEnvelope<P>> & { type: P } & M[P];
}[K];
