import type { CopyObjectCommandOutput, DeleteObjectCommandOutput, PutObjectCommandOutput } from '@aws-sdk/client-s3';
import type { Stream } from 'strop';
import { ratelimited, requestStep, type FaultUow, type RateOptions } from '@ryvulet/core';
import { S3Connector, type CopyRequest, type DeleteRequest, type PutRequest, type S3ConnectorOptions } from './connector.ts';

/** Options for the S3 sinks and queries. */
export interface S3StepOptions extends S3ConnectorOptions, RateOptions {
  /** Concurrent requests (default: env `S3_PARALLEL`, `PARALLEL`, else 8). */
  parallel?: number;
}

/** The parallelism for an S3 step. */
export function s3Parallel(options: S3StepOptions): number {
  return options.parallel ?? (Number(process.env['S3_PARALLEL']) || Number(process.env['PARALLEL']) || 8);
}

/** Put each uow's `putRequest` (uows without one pass through), adding `putResponse`. */
export function putObjectToS3(
  options: S3StepOptions = {},
): <U extends { readonly putRequest?: PutRequest | undefined } & FaultUow>(
  uows: Stream<U>,
) => Stream<U & { readonly putResponse?: PutObjectCommandOutput }> {
  const connector = new S3Connector(options);
  const step = requestStep('putRequest', 'putResponse', (r: PutRequest) => connector.putObject(r), s3Parallel(options));
  return (uows) => step(ratelimited(uows, options));
}

/** Delete each uow's `deleteRequest` (uows without one pass through), adding `deleteResponse`. */
export function deleteObjectFromS3(
  options: S3StepOptions = {},
): <U extends { readonly deleteRequest?: DeleteRequest | undefined } & FaultUow>(
  uows: Stream<U>,
) => Stream<U & { readonly deleteResponse?: DeleteObjectCommandOutput }> {
  const connector = new S3Connector(options);
  const step = requestStep('deleteRequest', 'deleteResponse', (r: DeleteRequest) => connector.deleteObject(r), s3Parallel(options));
  return (uows) => step(ratelimited(uows, options));
}

/** Copy each uow's `copyRequest` (uows without one pass through), adding `copyResponse`. */
export function copyS3Object(
  options: S3StepOptions = {},
): <U extends { readonly copyRequest?: CopyRequest | undefined } & FaultUow>(
  uows: Stream<U>,
) => Stream<U & { readonly copyResponse?: CopyObjectCommandOutput }> {
  const connector = new S3Connector(options);
  const step = requestStep('copyRequest', 'copyResponse', (r: CopyRequest) => connector.copyObject(r), s3Parallel(options));
  return (uows) => step(ratelimited(uows, options));
}
