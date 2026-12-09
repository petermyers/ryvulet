import type { EventEnvelope } from './events.ts';

/**
 * A unit of work: one event (and the record it came from) moving through a pipeline.
 * Each step returns a new uow with more fields, e.g. `Uow<E> & { updateRequest: ... }`.
 */
export interface Uow<E extends EventEnvelope = EventEnvelope, R = unknown> {
  /** The id of the pipeline (rule) processing this uow. */
  readonly pipeline: string;
  /** The raw Lambda record (Kinesis, SQS, DynamoDB stream, ...). */
  readonly record: R;
  readonly event: E;
}
