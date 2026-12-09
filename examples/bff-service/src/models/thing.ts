import { ttl, timestampCondition, updateExpression, type UpdateRequest } from '@ryvulet/dynamodb';

export const DISCRIMINATOR = 'thing';
export const ELEMENT_DISCRIMINATOR = 'element';
/** Elements are stored under the thing's pk, with sort key `elements|<id>`. */
export const ELEMENTS = 'elements';

export type Status = 'SUBMITTED' | 'RESUBMITTED' | 'REJECTED' | 'APPROVED';

/** A thing, as the service's API and events show it. */
export interface Thing {
  id: string;
  name: string;
  description?: string;
  status?: Status;
  lastModifiedBy?: string;
  timestamp?: number;
  elements?: Element[];
}

export interface Element {
  id: string;
  name: string;
}

/** Fields every item in the table has. */
interface Stored {
  pk: string;
  sk: string;
  discriminator: string;
  timestamp: number;
  lastModifiedBy?: string;
  deleted?: boolean | null;
  latched?: boolean | null;
  ttl?: number;
  awsregion?: string;
}

/** A thing's item in the table. */
export interface ThingItem extends Stored {
  discriminator: typeof DISCRIMINATOR;
  name: string;
  description?: string;
  status?: Status;
}

/** An element's item in the table. */
export interface ElementItem extends Stored {
  discriminator: typeof ELEMENT_DISCRIMINATOR;
  name: string;
}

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
