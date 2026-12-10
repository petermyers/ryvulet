import type { Stream } from 'strop';
import type { EventEnvelope, EventMap, EventType } from './events.ts';
import { faulty } from './faults.ts';
import type { SourceRecord } from './uow.ts';

/**
 * The Standard Schema interface (https://standardschema.dev), which zod, valibot, arktype
 * and other validators implement. Copied here, as the spec intends, so core has no
 * dependency on any of them.
 */
export interface StandardSchemaV1<Input = unknown, Output = Input> {
  readonly '~standard': StandardSchemaV1.Props<Input, Output>;
}

/** The Standard Schema types. */
export declare namespace StandardSchemaV1 {
  /** A schema's properties. */
  export interface Props<Input = unknown, Output = Input> {
    readonly version: 1;
    readonly vendor: string;
    readonly validate: (value: unknown) => Result<Output> | Promise<Result<Output>>;
    readonly types?: Types<Input, Output> | undefined;
  }
  /** What validating returns. */
  export type Result<Output> = SuccessResult<Output> | FailureResult;
  /** A value that matches the schema, as the schema outputs it. */
  export interface SuccessResult<Output> {
    readonly value: Output;
    readonly issues?: undefined;
  }
  /** Why a value doesn't match the schema. */
  export interface FailureResult {
    readonly issues: ReadonlyArray<Issue>;
  }
  /** One way a value doesn't match. */
  export interface Issue {
    readonly message: string;
    readonly path?: ReadonlyArray<PropertyKey | PathSegment> | undefined;
  }
  /** A step in an issue's path. */
  export interface PathSegment {
    readonly key: PropertyKey;
  }
  /** The schema's input and output types. */
  export interface Types<Input = unknown, Output = Input> {
    readonly input: Input;
    readonly output: Output;
  }
}

/**
 * Schemas for a service's events, by event type: each validates an event of that type (its
 * payload; the envelope fields may be left out of the schema) and outputs that payload.
 * Types with the same payload can share a schema; types without one aren't validated. Use
 * with the `schemas` option of `handler`, for events from other services. (For changes to
 * your own table, validate the items instead: `fromDynamodb`'s `schemas`, by entity.)
 */
export type EventSchemas<M extends EventMap = EventMap> = {
  readonly [K in EventType<M>]?: StandardSchemaV1<unknown, M[K]>;
};

/** Thrown (and so faulting its uow) for a value that doesn't match its schema. */
export class SchemaValidationError extends Error {
  override name = 'SchemaValidationError';
  readonly issues: ReadonlyArray<StandardSchemaV1.Issue>;

  constructor(subject: string, issues: ReadonlyArray<StandardSchemaV1.Issue>) {
    super(`${subject} doesn't match its schema: ${issues.map(describe).join('; ')}`);
    this.issues = issues;
  }
}

/**
 * `value` validated by `schema`: the schema's output, or a {@link SchemaValidationError}
 * naming `subject` (e.g. "Event e1 (thing-created)").
 */
export async function validate<T>(schema: StandardSchemaV1<unknown, T>, value: unknown, subject: string): Promise<T> {
  const result = await schema['~standard'].validate(value);
  if (result.issues) throw new SchemaValidationError(subject, result.issues);
  return result.value;
}

function describe(issue: StandardSchemaV1.Issue): string {
  const path = (issue.path ?? []).map((p) => String(typeof p === 'object' ? p.key : p)).join('.');
  return path ? `${path}: ${issue.message}` : issue.message;
}

/**
 * Validate each event that has a schema. A match continues with the schema's output merged
 * over the event (so its coercions and defaults apply, and the envelope is kept); a mismatch
 * is a fault carrying a {@link SchemaValidationError}. Uows without an event (from
 * record-only sources) pass through.
 */
export function validateEvents<S extends SourceRecord>(uows: Stream<S>, schemas: EventSchemas, parallel = 8): Stream<S> {
  return uows
    .map((uow) =>
      faulty(uow, async (): Promise<S> => {
        const event = (uow as { event?: EventEnvelope }).event;
        const schema = event && schemas[event.type];
        if (!event || !schema) return uow;
        const payload = await validate(schema, event, `Event ${event.id} (${event.type})`);
        return { ...uow, event: { ...event, ...payload } };
      }),
    )
    .parallel(parallel);
}
