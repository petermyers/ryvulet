import type { Stream } from 'strop';
import { retryable } from './retry.ts';
import type { EventEnvelope } from './events.ts';
import type { EventSchemas } from './schema.ts';

/**
 * A uow for a {@link Publisher}: its `emit` is published (if it has one). `event` stays
 * the event that triggered the uow.
 */
export interface PublishUow {
  readonly emit?: EventEnvelope | undefined;
  /** Tagged on the published event. */
  readonly pipeline?: string | undefined;
}

/**
 * Publishes the `emit` of every uow it is given, passing the uows on. Failures are
 * {@link Fault}s for the uow (or batch) concerned.
 */
export type Publisher = <U extends PublishUow>(uows: Stream<U>) => Stream<U>;

let defaultPublisher: Publisher | undefined;

/**
 * Set the publisher used wherever none is given: for fault events when the handler has no
 * `publish` option, and for flavors that publish (`cdc`, `evaluate`, `job`, `expired`) when
 * the rule has none. Set it once, e.g. in the module that defines the handlers:
 * `setDefaultPublish(publishToEventBridge())`. It is read when a pipeline runs, so rules
 * built before it is set use it too. `undefined` clears it.
 */
export function setDefaultPublish(publish: Publisher | undefined): void {
  defaultPublisher = publish;
}

/**
 * The publisher for a step that publishes: `publish`, else the default (see
 * {@link setDefaultPublish}). Throws if there is neither, naming `user` in the error.
 */
export function publisherFor(publish: Publisher | undefined, user: string): Publisher {
  const found = publish ?? defaultPublisher;
  if (!found) throw new Error(`${user} has no publisher: give it a publish option, or call setDefaultPublish`);
  return found;
}

/** Options for {@link assemble} and {@link handler}. */
export interface Options {
  /** Publishes fault events (default: the one set with {@link setDefaultPublish}). */
  publish?: Publisher;
  /**
   * Errors that should fail the invocation (so the batch is retried) instead of becoming
   * faults. Default: retryable AWS errors, when `STREAM_RETRY_ENABLED=true`.
   */
  retryable?: (error: unknown) => boolean;
  /** Only run these rules (default: env `ENABLED_PIPELINES`, comma-separated; empty = all). */
  enabledPipelines?: readonly string[];
  /** Never run these rules (default: env `DISABLED_PIPELINES`). */
  disabledPipelines?: readonly string[];
  /** Largest publish request in bytes (default: env `MAX_REQ_SIZE`, else 256 KiB). */
  maxRequestSize?: number;
  /**
   * Validate events against these schemas (by event type) before any rule sees them; an
   * event that doesn't match is a fault. Types without a schema aren't validated.
   */
  schemas?: EventSchemas;
  /** Values larger than this many bytes are compressed in fault events (default: env `COMPRESSION_THRESHOLD`, else 10 KiB). */
  compressionThreshold?: number;
}

/** `options` with every default filled in from the environment. */
export function resolveOptions(options: Options = {}): Required<Omit<Options, 'publish' | 'schemas'>> & Pick<Options, 'publish' | 'schemas'> {
  return {
    publish: options.publish ?? defaultPublisher,
    schemas: options.schemas,
    retryable: options.retryable ?? retryable,
    enabledPipelines: options.enabledPipelines ?? list(process.env['ENABLED_PIPELINES']),
    disabledPipelines: options.disabledPipelines ?? list(process.env['DISABLED_PIPELINES']),
    maxRequestSize: options.maxRequestSize ?? (Number(process.env['MAX_REQ_SIZE']) || 1024 * 256),
    compressionThreshold: options.compressionThreshold ?? (Number(process.env['COMPRESSION_THRESHOLD']) || 1024 * 10),
  };
}

function list(value: string | undefined): string[] {
  return (value ?? '')
    .split(',')
    .map((s) => s.trim())
    .filter((s) => s.length > 0);
}
