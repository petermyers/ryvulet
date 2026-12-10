import { assemble, type EventEnvelope, type Options, type Rule, type SourceOptions, type Uow } from '@ryvulet/core';
import type { FirehoseTransformed } from './flavors/firehoseTransform.ts';
import type { FirehoseRecord, FirehoseTransformationEvent, FirehoseTransformationResult } from './records.ts';
import { fromFirehose } from './source.ts';

/**
 * The handler for a Firehose data transformation: runs the rules over the records and
 * answers Firehose with a result for every record: `Ok` with the transformed data for those
 * a `firehoseTransform` rule transformed (the first such rule, if several did), `Dropped`
 * for the rest. A record that faults is dropped, and its fault published, as usual.
 */
export function firehoseHandler(
  rules: readonly Rule<Uow<EventEnvelope>>[],
  options: Options & SourceOptions = {},
): (event: FirehoseTransformationEvent, context?: unknown) => Promise<FirehoseTransformationResult> {
  const order = new Map(rules.map((rule, i) => [rule.id, i]));
  const { claimCheck, ...assembleOptions } = options;
  return async (event) => {
    const out = await assemble(fromFirehose(event, claimCheck ? { claimCheck } : {}), rules, assembleOptions).toArray();
    const results = new Map<string, Uow<EventEnvelope> & FirehoseTransformed>();
    for (const uow of out) {
      if (!isTransformed(uow)) continue;
      const { recordId } = uow.record as FirehoseRecord;
      const current = results.get(recordId);
      if (!current || order.get(uow.pipeline)! < order.get(current.pipeline)!) results.set(recordId, uow);
    }
    return {
      records: event.records.map((record) => {
        const done = results.get(record.recordId);
        return done
          ? { recordId: record.recordId, result: done.result, data: done.data, metadata: done.metadata }
          : { recordId: record.recordId, result: 'Dropped', data: record.data };
      }),
    };
  };
}

function isTransformed(uow: Uow<EventEnvelope>): uow is Uow<EventEnvelope> & FirehoseTransformed {
  return (uow as Partial<FirehoseTransformed>).result === 'Ok' && typeof (uow as Partial<FirehoseTransformed>).data === 'string';
}
