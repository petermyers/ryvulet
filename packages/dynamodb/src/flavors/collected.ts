import type { EventEnvelope, Uow } from '@ryvulet/core';

/** An event as `collect` stores it in the micro event store. */
export interface CollectedItem {
  pk: string;
  sk: 'EVENT';
  discriminator: 'EVENT';
  timestamp: number;
  awsregion?: string | undefined;
  sequenceNumber?: string | undefined;
  ttl: number;
  expire?: boolean | string | undefined;
  /** The correlation key. */
  data?: string | undefined;
  event: EventEnvelope;
}

/** An event as `correlate` stores it again, under a correlation key. */
export interface CorrelationItem {
  pk: string;
  sk: string;
  discriminator: 'CORREL';
  timestamp: number;
  awsregion?: string | undefined;
  sequenceNumber?: string | undefined;
  ttl: number;
  expire?: boolean | string | undefined;
  suffix?: string | undefined;
  ruleId: string;
  event: EventEnvelope;
}

/** Where a collected event came from, once `uow.event` is the collected event itself. */
export interface CollectedMeta {
  readonly id: string;
  readonly sequenceNumber?: string | undefined;
  readonly ttl?: number | undefined;
  readonly expire?: boolean | string | undefined;
  readonly pk: string;
  readonly data?: string | undefined;
  /** The key the event was collected or correlated under. */
  readonly correlationKey: string | undefined;
  readonly suffix?: string | undefined;
  /** Stored by `correlate` rather than `collect`. */
  readonly correlation: boolean;
}

/** The item a change event inserted, if it is a newly collected (or correlated) event. */
export function insertedItem(event: EventEnvelope, correlations: boolean): CollectedItem | CorrelationItem | undefined {
  const item = event.raw?.new as Partial<CollectedItem | CorrelationItem> | undefined;
  if (!item || event.raw?.old || !item.event) return undefined;
  if (item.sk === 'EVENT' || (correlations && item.discriminator === 'CORREL')) return item as CollectedItem | CorrelationItem;
  return undefined;
}

/** The uow for the collected event itself (we want the event that was stored, not that it was stored). */
export function normalize<U extends Uow>(uow: U, item: CollectedItem | CorrelationItem): U & { meta: CollectedMeta } {
  const correlation = item.discriminator === 'CORREL';
  return {
    ...uow,
    meta: {
      id: uow.event.id,
      sequenceNumber: item.sequenceNumber,
      ttl: item.ttl,
      expire: item.expire,
      pk: item.pk,
      data: correlation ? undefined : item.data,
      correlationKey: correlation ? item.pk : item.data,
      suffix: correlation ? item.suffix : undefined,
      correlation,
    },
    event: item.event,
  };
}

/** `handles` for flavors that see collected events: their type is only known once unwrapped. */
export const ALL_TYPES = (): boolean => true;
