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

/** Several uows sent in one request (a batch write, a batched publish). */
export interface BatchUow<U extends object = Uow> {
  readonly batch: readonly U[];
}

/** What a {@link Fault} carries: a uow (possibly only its record, if decoding failed) or a batch. */
export type FaultUow = Partial<Uow> | BatchUow<Partial<Uow>>;
