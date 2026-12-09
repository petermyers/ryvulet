export { assemble } from './assemble.ts';
export type { Event, EventEnvelope, EventMap, EventType, EventTypeMatcher, Matched } from './events.ts';
export { matchesEventType } from './events.ts';
export {
  FAULT_COMPRESSION_IGNORE,
  FAULT_EVENT_TYPE,
  Fault,
  faulty,
  limitFaultSize,
  toFaultEvent,
  type FaultEvent,
} from './faults.ts';
export { flavors } from './flavors/index.ts';
export type { MaterializeRule, UpdateRequest, Updater } from './flavors/materialize.ts';
export { handler, type Source } from './handler.ts';
export { resolveOptions, type Options, type PublishUow, type Publisher } from './options.ts';
export { isRetryableError, retryable } from './retry.ts';
export type { BaseRule, Rule } from './rules.ts';
export type { BatchUow, SourceUow, Uow } from './uow.ts';
export { COMPRESSION_PREFIX, compress, decompress, type CompressionOptions } from './util/compression.ts';
export { trimAndRedact } from './util/redact.ts';
