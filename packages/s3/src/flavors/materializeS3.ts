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
import type { DeleteRequest, GetRequest, GetResponse, PutRequest } from '../connector.ts';
import { getObjectFromS3 } from '../queries.ts';
import { deleteObjectFromS3, putObjectToS3, type S3StepOptions } from '../sinks.ts';

type In<M extends EventMap, ET, S> = Stepped<Compacted<Uow<Matched<M, ET>>>, S>;
type Got<M extends EventMap, ET, S> = In<M, ET, S> & { readonly getRequest?: GetRequest | undefined; readonly getResponse?: GetResponse };

/** A {@link materializeS3} rule. */
export interface MaterializeS3Rule<M extends EventMap, ET extends EventTypeMatcher<M>, S = never>
  extends BaseRule<M, ET>,
    CommonSteps<Uow<Matched<M, ET>>, S>,
    Omit<S3StepOptions, 'parallel'> {
  /** Get an object first (results in `uow.getResponse`). */
  toGetRequest?: (uow: In<M, ET, S>) => GetRequest | undefined;
  /** The object to write, if any. */
  toPutRequest?: (uow: Got<M, ET, S>) => PutRequest | undefined | Promise<PutRequest | undefined>;
  /** The object to delete, if any. */
  toDeleteRequest?: (uow: Got<M, ET, S>) => DeleteRequest | undefined | Promise<DeleteRequest | undefined>;
}

/** Materialized view in S3: write (or delete) an object per matching event, e.g. to build an event lake or a static site. */
export function materializeS3<M extends EventMap>(): <const ET extends EventTypeMatcher<M>, S = never>(
  rule: MaterializeS3Rule<M, ET, S>,
) => Rule {
  return <const ET extends EventTypeMatcher<M>, S = never>(rule: MaterializeS3Rule<M, ET, S>) => {
    const parallel = parallelOf(rule);
    const get = getObjectFromS3(rule);
    const put = putObjectToS3(rule);
    const del = deleteObjectFromS3(rule);
    return toRule('materializeS3', rule, (uows: Stream<Uow<EventEnvelope>>) => {
      const got = faultyStep(commonSteps(onEvents(uows, rule), rule), parallel, (u) => ({ ...u, getRequest: rule.toGetRequest?.(u) })).through(get);
      const written = faultyStep(got, parallel, async (u) => ({ ...u, putRequest: await rule.toPutRequest?.(u) })).through(put);
      return faultyStep(written, parallel, async (u) => ({ ...u, deleteRequest: await rule.toDeleteRequest?.(u) })).through(del);
    });
  };
}

/** The S3 flavors, typed for a service's events: `const { materializeS3 } = s3<Events>()`. */
export function s3<M extends EventMap>(): { materializeS3: ReturnType<typeof materializeS3<M>> } {
  return { materializeS3: materializeS3<M>() };
}
