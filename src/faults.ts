import type { Uow } from './uow.ts';

/**
 * A handled failure: processing `uow` failed. The stream carries on with the other uows,
 * and the fault is published as a `fault` event at the end of the invocation. (Any other
 * error fails the invocation, so the batch is retried.)
 */
export class Fault extends Error {
  override name = 'Fault';
  readonly uow: Uow;

  constructor(cause: unknown, uow: Uow) {
    super(cause instanceof Error ? cause.message : String(cause), { cause });
    this.uow = uow;
  }
}

/** Run `f(uow)`, turning a failure into a {@link Fault} for that uow. */
export async function faulty<U extends Uow, R>(uow: U, f: (uow: U) => R | Promise<R>): Promise<R> {
  try {
    return await f(uow);
  } catch (error) {
    throw error instanceof Fault ? error : new Fault(error, uow);
  }
}
