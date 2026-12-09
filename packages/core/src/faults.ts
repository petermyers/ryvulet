import { randomUUID } from 'node:crypto';
import type { EventEnvelope } from './events.ts';
import type { FaultUow, Uow } from './uow.ts';
import { compress, type CompressionOptions } from './util/compression.ts';
import { trimAndRedact } from './util/redact.ts';

/** The type of fault events. */
export const FAULT_EVENT_TYPE = 'fault';

/**
 * A handled failure: processing `uow` failed. The stream carries on with the other uows,
 * and the fault is published as a `fault` event at the end of the invocation. (Any other
 * error fails the invocation, so the batch is retried.)
 */
export class Fault extends Error {
  override name = 'Fault';
  /** The uow that failed (a batch uow for batched requests). */
  readonly uow: FaultUow;

  constructor(cause: unknown, uow: FaultUow) {
    super(cause instanceof Error ? cause.message : String(cause), { cause });
    this.uow = uow;
  }
}

/** Run `f(uow)`, turning a failure into a {@link Fault} for that uow. */
export async function faulty<U extends FaultUow, R>(uow: U, f: (uow: U) => R | Promise<R>): Promise<R> {
  try {
    return await f(uow);
  } catch (error) {
    throw error instanceof Fault ? error : new Fault(error, uow);
  }
}

/** The event published for each fault: the same shape as aws-lambda-stream's. */
export interface FaultEvent extends EventEnvelope<typeof FAULT_EVENT_TYPE> {
  partitionKey: string;
  tags: { functionname: string; pipeline: string };
  err: { name: string; message: string; stack?: string | undefined };
  uow: Record<string, unknown>;
}

/** The fault event for `fault`. `err` describes the original failure. */
export function toFaultEvent(fault: Fault): FaultEvent {
  const cause = fault.cause instanceof Error ? fault.cause : fault;
  return {
    id: randomUUID(),
    partitionKey: randomUUID(),
    type: FAULT_EVENT_TYPE,
    timestamp: Date.now(),
    tags: {
      functionname: process.env['AWS_LAMBDA_FUNCTION_NAME'] ?? 'undefined',
      pipeline: (fault.uow as Partial<Uow>).pipeline ?? 'undefined',
    },
    err: { name: cause.name, message: cause.message, stack: cause.stack },
    uow: trimAndRedact(fault.uow),
  };
}

/** Fields never worth compressing in a fault: the record is what gets resubmitted. */
export const FAULT_COMPRESSION_IGNORE: readonly string[] = ['uow', 'batch', 'record', 'kinesis', 'data'];

/**
 * A fault event that fits in one publish request: if it is larger than `maxRequestSize`
 * (after compression), keep only what is needed to resubmit: the record(s).
 */
export function limitFaultSize(
  fault: FaultEvent,
  options: { maxRequestSize: number; compressionThreshold?: number },
): FaultEvent {
  const json = JSON.stringify(
    fault,
    compress({ compressionThreshold: options.compressionThreshold, compressionIgnore: FAULT_COMPRESSION_IGNORE }),
  );
  if (Buffer.byteLength(json) <= options.maxRequestSize) return fault;
  const { batch, record } = fault.uow as { batch?: Array<{ record?: unknown }>; record?: unknown };
  return { ...fault, uow: batch ? { batch: batch.map((u) => ({ record: u.record })) } : { record } };
}

/**
 * An event as JSON for publishing: large values compressed (in a fault event, not the
 * fields needed to resubmit it).
 */
export function serializeEvent(event: EventEnvelope, options: CompressionOptions = {}): string {
  return JSON.stringify(
    event,
    compress(event.type === FAULT_EVENT_TYPE ? { ...options, compressionIgnore: FAULT_COMPRESSION_IGNORE } : options),
  );
}
