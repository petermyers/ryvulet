import type { Stream } from 'strop';
import {
  commonSteps,
  faultyStep,
  onEvents,
  parallelOf,
  toRule,
  type BaseRule,
  type Compacted,
  type CommonSteps,
  type EventEnvelope,
  type EventMap,
  type EventTypeMatcher,
  type Matched,
  type Rule,
  type Stepped,
  type Uow,
} from '@ryvulet/core';
import type { WriteRequest } from '../connector.ts';
import { writeRecords, type WriteRecordsOptions } from '../sinks.ts';

type In<M extends EventMap, ET, S> = Stepped<Compacted<Uow<Matched<M, ET>>>, S>;

/** A {@link materializeTimestream} rule. */
export interface MaterializeTimestreamRule<M extends EventMap, ET extends EventTypeMatcher<M>, S = never>
  extends BaseRule<M, ET>,
    CommonSteps<Uow<Matched<M, ET>>, S>,
    Omit<WriteRecordsOptions, 'parallel'> {
  /** The records to write, if any. */
  toWriteRequest: (uow: In<M, ET, S>) => WriteRequest | undefined | Promise<WriteRequest | undefined>;
}

/** Materialized time series: write Timestream records for each matching event, e.g. for metrics and dashboards. */
export function materializeTimestream<M extends EventMap>(): <const ET extends EventTypeMatcher<M>, S = never>(
  rule: MaterializeTimestreamRule<M, ET, S>,
) => Rule {
  return <const ET extends EventTypeMatcher<M>, S = never>(rule: MaterializeTimestreamRule<M, ET, S>) => {
    const parallel = parallelOf(rule);
    const write = writeRecords(rule);
    return toRule('materializeTimestream', rule, (uows: Stream<Uow<EventEnvelope>>) =>
      faultyStep(commonSteps(onEvents(uows, rule), rule), parallel, async (u) => ({ ...u, writeRequest: await rule.toWriteRequest(u) })).through(
        write,
      ),
    );
  };
}

/** The Timestream flavors, typed for a service's events: `const { materializeTimestream } = timestream<Events>()`. */
export function timestream<M extends EventMap>(): { materializeTimestream: ReturnType<typeof materializeTimestream<M>> } {
  return { materializeTimestream: materializeTimestream<M>() };
}
