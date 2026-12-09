import type { EventEnvelope } from './events.ts';

/**
 * A unit of work: one event (and the record it came from) moving through a pipeline.
 * Each step returns a new uow with more fields, e.g. `Uow<E> & { updateRequest: ... }`.
 */
export interface Uow<E extends EventEnvelope = EventEnvelope, R = unknown> extends SourceUow<E, R> {
  /** The id of the pipeline (rule) processing this uow. */
  readonly pipeline: string;
}

/** A uow as a source creates it, before `assemble` hands it to a pipeline. */
export interface SourceUow<E extends EventEnvelope = EventEnvelope, R = unknown> {
  /** The raw Lambda record (Kinesis, SQS, DynamoDB stream, ...). */
  readonly record: R;
  readonly event: E;
}

/**
 * A uow from a record-only source (`fromSqs`, `fromSns`, `fromS3`): just the record, for a
 * hand-written {@link pipeline} to make sense of.
 */
export interface SourceRecord<R = unknown> {
  readonly record: R;
}

/** A record-only uow in a pipeline. */
export interface RecordUow<R = unknown> extends SourceRecord<R> {
  /** The id of the pipeline (rule) processing this uow. */
  readonly pipeline: string;
}

/**
 * The uows a source's rules get: typed events for event sources, records for record-only
 * sources.
 */
export type RuleUow<S> = S extends { readonly event: EventEnvelope } ? Uow<EventEnvelope> : S & { readonly pipeline: string };

/** Several uows sent in one request (a batch write, a batched publish). */
export interface BatchUow<U extends object = Uow> {
  readonly batch: readonly U[];
}

/** What a {@link Fault} carries: a uow (possibly only its record, if decoding failed) or a batch. */
export type FaultUow = Partial<Uow> | BatchUow<Partial<Uow>>;
