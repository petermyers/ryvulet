import type { ListEventSourceMappingsCommandOutput } from '@aws-sdk/client-lambda';
import type { Stream } from 'strop';
import { requestStep, type FaultUow } from '@ryvulet/core';
import { LambdaConnector, type ListEventSourceMappingsRequest } from './connector.ts';
import type { LambdaStepOptions } from './sinks.ts';

/**
 * List the event source mappings for each uow's `listEventSourceMappingsRequest` (uows
 * without one pass through), adding `listEventSourceMappingsResponse`. (Upstream's
 * `listRequest`, which is also the S3 list's field.)
 */
export function listEventSourceMappings(
  options: LambdaStepOptions = {},
): <U extends { readonly listEventSourceMappingsRequest?: ListEventSourceMappingsRequest | undefined } & FaultUow>(
  uows: Stream<U>,
) => Stream<U & { readonly listEventSourceMappingsResponse?: ListEventSourceMappingsCommandOutput }> {
  const connector = new LambdaConnector(options);
  return requestStep(
    'listEventSourceMappingsRequest',
    'listEventSourceMappingsResponse',
    (r: ListEventSourceMappingsRequest) => connector.listEventSourceMappings(r),
    options.parallel ?? 1,
  );
}
