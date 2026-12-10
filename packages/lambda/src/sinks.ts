import type {
  CreateEventSourceMappingCommandOutput,
  DeleteEventSourceMappingCommandOutput,
  InvokeCommandOutput,
  UpdateEventSourceMappingCommandOutput,
} from '@aws-sdk/client-lambda';
import type { Stream } from 'strop';
import { ratelimited, requestStep, type ClientOptions, type FaultUow, type RateOptions } from '@ryvulet/core';
import {
  LambdaConnector,
  type CreateEventSourceMappingRequest,
  type DeleteEventSourceMappingRequest,
  type InvokeRequest,
  type UpdateEventSourceMappingRequest,
} from './connector.ts';

/** Options for the Lambda steps. */
export interface LambdaStepOptions extends ClientOptions, RateOptions {
  /**
   * Concurrent requests (default for invoking: env `LAMBDA_PARALLEL`, `PARALLEL`, else 8; for
   * event source mappings: 1, as their API has low rate limits).
   */
  parallel?: number;
}

/**
 * Invoke a function with each uow's `invokeRequest` (uows without one pass through), adding
 * `invokeResponse`. The response's `Payload` holds the function's result as bytes.
 */
export function invokeLambda(
  options: LambdaStepOptions = {},
): <U extends { readonly invokeRequest?: InvokeRequest | undefined } & FaultUow>(
  uows: Stream<U>,
) => Stream<U & { readonly invokeResponse?: InvokeCommandOutput }> {
  const connector = new LambdaConnector(options);
  const parallel = options.parallel ?? (Number(process.env['LAMBDA_PARALLEL']) || Number(process.env['PARALLEL']) || 8);
  const step = requestStep('invokeRequest', 'invokeResponse', (r: InvokeRequest) => connector.invoke(r), parallel);
  return (uows) => step(ratelimited(uows, options));
}

/**
 * Create an event source mapping for each uow's `createEventSourceMappingRequest` (uows
 * without one pass through), adding `createEventSourceMappingResponse`. (Upstream's
 * `createRequest`, renamed so it can't be mistaken for another service's request.)
 */
export function createEventSourceMapping(
  options: LambdaStepOptions = {},
): <U extends { readonly createEventSourceMappingRequest?: CreateEventSourceMappingRequest | undefined } & FaultUow>(
  uows: Stream<U>,
) => Stream<U & { readonly createEventSourceMappingResponse?: CreateEventSourceMappingCommandOutput }> {
  const connector = new LambdaConnector(options);
  const step = requestStep(
    'createEventSourceMappingRequest',
    'createEventSourceMappingResponse',
    (r: CreateEventSourceMappingRequest) => connector.createEventSourceMapping(r),
    options.parallel ?? 1,
  );
  return (uows) => step(ratelimited(uows, options));
}

/**
 * Change an event source mapping for each uow's `updateEventSourceMappingRequest` (uows
 * without one pass through), adding `updateEventSourceMappingResponse`. (Upstream's
 * `updateRequest`, which is also the DynamoDB update's field.)
 */
export function updateEventSourceMapping(
  options: LambdaStepOptions = {},
): <U extends { readonly updateEventSourceMappingRequest?: UpdateEventSourceMappingRequest | undefined } & FaultUow>(
  uows: Stream<U>,
) => Stream<U & { readonly updateEventSourceMappingResponse?: UpdateEventSourceMappingCommandOutput }> {
  const connector = new LambdaConnector(options);
  const step = requestStep(
    'updateEventSourceMappingRequest',
    'updateEventSourceMappingResponse',
    (r: UpdateEventSourceMappingRequest) => connector.updateEventSourceMapping(r),
    options.parallel ?? 1,
  );
  return (uows) => step(ratelimited(uows, options));
}

/**
 * Delete an event source mapping for each uow's `deleteEventSourceMappingRequest` (uows
 * without one pass through), adding `deleteEventSourceMappingResponse`. (Upstream's
 * `deleteRequest`, which is also the S3 delete's field.)
 */
export function deleteEventSourceMapping(
  options: LambdaStepOptions = {},
): <U extends { readonly deleteEventSourceMappingRequest?: DeleteEventSourceMappingRequest | undefined } & FaultUow>(
  uows: Stream<U>,
) => Stream<U & { readonly deleteEventSourceMappingResponse?: DeleteEventSourceMappingCommandOutput }> {
  const connector = new LambdaConnector(options);
  const step = requestStep(
    'deleteEventSourceMappingRequest',
    'deleteEventSourceMappingResponse',
    (r: DeleteEventSourceMappingRequest) => connector.deleteEventSourceMapping(r),
    options.parallel ?? 1,
  );
  return (uows) => step(ratelimited(uows, options));
}
