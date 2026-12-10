import type { WriteRecordsCommandOutput } from '@aws-sdk/client-timestream-write';
import type { Stream } from 'strop';
import { requestStep, type ClientOptions, type FaultUow } from '@ryvulet/core';
import { TimestreamConnector, type WriteRequest } from './connector.ts';

/** Options for {@link writeRecords}. */
export interface WriteRecordsOptions extends ClientOptions {
  /** Concurrent requests (default: env `TIMESTREAM_PARALLEL`, `PARALLEL`, else 8). */
  parallel?: number;
}

/** Write each uow's `writeRequest` (uows without one pass through), adding `writeResponse`. */
export function writeRecords(
  options: WriteRecordsOptions = {},
): <U extends { readonly writeRequest?: WriteRequest | undefined } & FaultUow>(
  uows: Stream<U>,
) => Stream<U & { readonly writeResponse?: WriteRecordsCommandOutput }> {
  const connector = new TimestreamConnector(options);
  const parallel = options.parallel ?? (Number(process.env['TIMESTREAM_PARALLEL']) || Number(process.env['PARALLEL']) || 8);
  return requestStep('writeRequest', 'writeResponse', (r: WriteRequest) => connector.writeRecords(r), parallel);
}
