import type { Stream } from 'strop';
import { retryable } from './retry.ts';
import type { EventEnvelope } from './events.ts';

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

/** Options for {@link assemble} and {@link handler}. */
export interface Options {
  /** Publishes fault events (and, for flavors that emit events, those too). */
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
  /** Values larger than this many bytes are compressed in fault events (default: env `COMPRESSION_THRESHOLD`, else 10 KiB). */
  compressionThreshold?: number;
}

/** `options` with every default filled in from the environment. */
export function resolveOptions(options: Options = {}): Required<Omit<Options, 'publish'>> & Pick<Options, 'publish'> {
  return {
    publish: options.publish,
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
