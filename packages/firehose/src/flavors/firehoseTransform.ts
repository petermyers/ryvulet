import type { Stream } from 'strop';
import {
  faultyStep,
  onEvents,
  parallelOf,
  toRule,
  type BaseRule,
  type EventEnvelope,
  type EventMap,
  type EventTypeMatcher,
  type Matched,
  type Rule,
  type Uow,
} from '@ryvulet/core';
import type { FirehoseMetadata } from '../records.ts';

type In<M extends EventMap, ET> = Uow<Matched<M, ET>>;

/** A {@link firehoseTransform} rule. */
export interface FirehoseTransformRule<M extends EventMap, ET extends EventTypeMatcher<M>> extends BaseRule<M, ET> {
  /** The record to deliver for an event (as JSON, one per line). */
  transform: (uow: In<M, ET>) => object;
  /** Record metadata, e.g. dynamic partitioning keys (default: `table` and the event's UTC year/month/day/hour/minute). */
  metadata?: (uow: In<M, ET>) => FirehoseMetadata;
  /** The default metadata's `table` partition key. */
  tableName?: string;
}

/** What {@link firehoseTransform} adds to a uow: its result for Firehose. */
export interface FirehoseTransformed {
  readonly transformed: object;
  readonly result: 'Ok';
  /** Base64 of the transformed record's JSON and a newline. */
  readonly data: string;
  readonly metadata: FirehoseMetadata;
}

/**
 * Transform the records of a Firehose delivery stream (with {@link firehoseHandler}): each
 * matching event becomes the record `transform` returns. Records no rule transforms are dropped.
 */
export function firehoseTransform<M extends EventMap>(): <const ET extends EventTypeMatcher<M>>(rule: FirehoseTransformRule<M, ET>) => Rule {
  return <const ET extends EventTypeMatcher<M>>(rule: FirehoseTransformRule<M, ET>) =>
    toRule('firehoseTransform', rule, (uows: Stream<Uow<EventEnvelope>>) =>
      faultyStep(onEvents(uows, rule), parallelOf(rule), (u): In<M, ET> & FirehoseTransformed => {
        const transformed = rule.transform(u);
        return {
          ...u,
          transformed,
          result: 'Ok',
          data: Buffer.from(`${JSON.stringify(transformed)}\n`).toString('base64'),
          metadata: rule.metadata
            ? rule.metadata(u)
            : { partitionKeys: { ...(rule.tableName === undefined ? {} : { table: rule.tableName }), ...spreadDateTime(u.event.timestamp) } },
        };
      }),
    );
}

/** The UTC year, month, day, hour and minute of `timestamp`, zero-padded, for partition keys. */
export function spreadDateTime(timestamp: number): { year: string; month: string; day: string; hour: string; minute: string } {
  const d = new Date(timestamp);
  const pad = (n: number) => String(n).padStart(2, '0');
  return {
    year: String(d.getUTCFullYear()),
    month: pad(d.getUTCMonth() + 1),
    day: pad(d.getUTCDate()),
    hour: pad(d.getUTCHours()),
    minute: pad(d.getUTCMinutes()),
  };
}

/** The Firehose flavors, typed for a service's events: `const { firehoseTransform } = firehose<Events>()`. */
export function firehose<M extends EventMap>(): { firehoseTransform: ReturnType<typeof firehoseTransform<M>> } {
  return { firehoseTransform: firehoseTransform<M>() };
}
