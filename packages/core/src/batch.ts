import type { Stream } from 'strop';
import { Fault } from './faults.ts';
import type { FaultUow } from './uow.ts';

/** Limits for {@link batchWithSize}. */
export interface SizedBatchOptions {
  /** Most entries per request. */
  batchSize: number;
  /** Largest request in bytes. */
  maxRequestSize: number;
  /** Largest single entry in bytes (default: `maxRequestSize`). */
  maxEntrySize?: number;
}

/**
 * Group uows into requests of at most `batchSize` entries and `maxRequestSize` bytes, where
 * `entrySize` is the size of a uow's request entry, or `undefined` if it has nothing to
 * send (such a uow is passed on alone, at once). A uow whose entry is too large even on
 * its own is a {@link Fault}.
 */
export function batchWithSize<U extends FaultUow>(
  uows: Stream<U>,
  entrySize: (uow: U) => number | undefined,
  options: SizedBatchOptions,
): Stream<U[]> {
  const maxEntrySize = Math.min(options.maxEntrySize ?? options.maxRequestSize, options.maxRequestSize);
  let batch: U[] = [];
  let total = 0;
  return uows.consume<U[]>({
    value(uow, ctl) {
      const size = entrySize(uow);
      if (size === undefined) {
        ctl.push([uow]);
      } else if (size > maxEntrySize) {
        ctl.error(new Fault(new Error(`Request size: ${size}, exceeded max: ${maxEntrySize}`), uow));
      } else {
        if (batch.length >= options.batchSize || total + size > options.maxRequestSize) {
          ctl.push(batch);
          batch = [];
          total = 0;
        }
        batch.push(uow);
        total += size;
      }
      ctl.next();
    },
    end(ctl) {
      if (batch.length > 0) ctl.push(batch);
      ctl.end();
    },
  });
}
