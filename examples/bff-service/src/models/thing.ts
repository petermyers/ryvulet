import { ttl, timestampCondition, updateExpression, type UpdateRequest } from '@ryvulet/dynamodb';
import { z } from 'zod';

export const DISCRIMINATOR = 'thing' as const;
export const ELEMENT_DISCRIMINATOR = 'element' as const;
/** Elements are stored under the thing's pk, with sort key `elements|<id>`. */
export const ELEMENTS = 'elements';

export const Status = z.enum(['SUBMITTED', 'RESUBMITTED', 'REJECTED', 'APPROVED']);
export type Status = z.infer<typeof Status>;

// Schemas are loose objects: attributes they don't list pass through (a tolerant reader).

export const Element = z.looseObject({ id: z.string(), name: z.string() });
export type Element = z.infer<typeof Element>;

/** A thing, as the service's API and events show it. */
export const Thing = z.looseObject({
  id: z.string(),
  name: z.string(),
  description: z.string().optional(),
  status: Status.optional(),
  lastModifiedBy: z.string().optional(),
  timestamp: z.number().optional(),
  elements: z.array(Element).optional(),
});
export type Thing = z.infer<typeof Thing>;

/** The payload of the domain events that carry a thing. */
export const ThingPayload = z.looseObject({ thing: Thing });

/** Fields every item in the table has. */
const Stored = z.looseObject({
  pk: z.string(),
  sk: z.string(),
  timestamp: z.number(),
  lastModifiedBy: z.string().optional(),
  deleted: z.boolean().nullable().optional(),
  latched: z.boolean().nullable().optional(),
  ttl: z.number().optional(),
  awsregion: z.string().optional(),
});

/** A thing's item in the table. */
export const ThingItem = Stored.extend({
  discriminator: z.literal(DISCRIMINATOR),
  name: z.string(),
  description: z.string().optional(),
  status: Status.optional(),
});
export type ThingItem = z.infer<typeof ThingItem>;

/** An element's item in the table. */
export const ElementItem = Stored.extend({
  discriminator: z.literal(ELEMENT_DISCRIMINATOR),
  name: z.string(),
});
export type ElementItem = z.infer<typeof ElementItem>;

/** The table's item schemas, by entity, for `fromDynamodb`'s `schemas`. */
export const ITEM_SCHEMAS: { thing: typeof ThingItem; element: typeof ElementItem } = { thing: ThingItem, element: ElementItem };

export type StatusEvent = 'thing-submitted' | 'thing-resubmitted' | 'thing-rejected' | 'thing-approved';

/** The event published when a thing reaches a status. */
export const STATUS_EVENTS: Readonly<Record<Status, StatusEvent>> = {
  SUBMITTED: 'thing-submitted',
  RESUBMITTED: 'thing-resubmitted',
  REJECTED: 'thing-rejected',
  APPROVED: 'thing-approved',
};

const EVENT_STATUS = Object.fromEntries(Object.entries(STATUS_EVENTS).map(([status, type]) => [type, status])) as Record<
  StatusEvent,
  Status
>;

/** The update that saves `thing` from an event (latched: the change came from a listener). */
export function toUpdateRequest(event: { type: string; timestamp: number; thing: Thing }): UpdateRequest {
  const { elements: _elements, id, ...thing } = event.thing;
  return {
    Key: { pk: id, sk: DISCRIMINATOR },
    ...updateExpression({
      ...thing,
      status: EVENT_STATUS[event.type as StatusEvent] ?? thing.status,
      discriminator: DISCRIMINATOR,
      lastModifiedBy: thing.lastModifiedBy ?? 'system',
      timestamp: event.timestamp,
      deleted: event.type === 'thing-deleted' ? true : null,
      latched: true,
      ttl: ttl(event.timestamp, 33),
      awsregion: process.env['AWS_REGION'],
    }),
    ...timestampCondition(),
  };
}

/** The thing an item and its related items (elements) make up; deleted items are left out. */
export function toThing(item: ThingItem, related: ReadonlyArray<Record<string, unknown>>): Thing {
  const elements = related
    .filter((r) => r['discriminator'] === ELEMENT_DISCRIMINATOR && !r['deleted'])
    .map((r) => ({ id: String(r['sk']).split('|')[1] ?? '', name: String(r['name']) }));
  return {
    id: item.pk,
    name: item.name,
    ...(item.description === undefined ? {} : { description: item.description }),
    ...(item.status === undefined ? {} : { status: item.status }),
    ...(item.lastModifiedBy === undefined ? {} : { lastModifiedBy: item.lastModifiedBy }),
    timestamp: item.timestamp,
    ...(elements.length > 0 ? { elements } : {}),
  };
}
