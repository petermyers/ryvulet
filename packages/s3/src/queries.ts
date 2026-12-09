import type { HeadObjectCommandOutput, ListObjectsV2CommandOutput, _Object } from '@aws-sdk/client-s3';
import { strop, type Stream } from 'strop';
import { Fault, requestStep, type FaultUow } from '@ryvulet/core';
import { S3Connector, type GetRequest, type GetResponse, type HeadRequest, type ListRequest } from './connector.ts';
import { s3Parallel, type S3StepOptions } from './sinks.ts';

/** Get each uow's `getRequest` (uows without one pass through), adding `getResponse` with the body as text. */
export function getObjectFromS3(
  options: S3StepOptions = {},
): <U extends { readonly getRequest?: GetRequest | undefined } & FaultUow>(uows: Stream<U>) => Stream<U & { readonly getResponse?: GetResponse }> {
  const connector = new S3Connector(options);
  return requestStep('getRequest', 'getResponse', (r: GetRequest) => connector.getObject(r), s3Parallel(options));
}

/** Get each uow's `getRequest`, adding `getResponse` with the body as bytes. */
export function getObjectFromS3AsByteArray(
  options: S3StepOptions = {},
): <U extends { readonly getRequest?: GetRequest | undefined } & FaultUow>(
  uows: Stream<U>,
) => Stream<U & { readonly getResponse?: Omit<GetResponse, 'Body'> & { Body: Uint8Array } }> {
  const connector = new S3Connector(options);
  return requestStep('getRequest', 'getResponse', (r: GetRequest) => connector.getObjectAsByteArray(r), s3Parallel(options));
}

/**
 * Stream each uow's `getRequest` object and emit a uow per line (per `delimiter`) as
 * `getResponse.line`, without reading the whole object into memory. Uows without a request
 * pass through.
 */
export function getObjectFromS3AsStream(
  options: S3StepOptions & { delimiter?: string; splitFilter?: (line: string) => boolean } = {},
): <U extends { readonly getRequest?: GetRequest | undefined } & FaultUow>(
  uows: Stream<U>,
) => Stream<U & { readonly getResponse?: { line: string } }> {
  const connector = new S3Connector(options);
  const { delimiter = '\n', splitFilter = () => true } = options;
  return <U extends { readonly getRequest?: GetRequest | undefined } & FaultUow>(uows: Stream<U>) =>
    uows
      .map((uow): Stream<U & { readonly getResponse?: { line: string } }> => {
        const request = uow.getRequest;
        if (!request) return strop([uow]);
        return strop(connector.getObjectStream(request))
          .flatMap((body) => strop(body))
          .splitBy(delimiter)
          .filter((line) => line.length > 0 && splitFilter(line))
          .map((line) => ({ ...uow, getResponse: { line } }))
          .catch(Error, (error) => {
            throw new Fault(error, uow);
          });
      })
      .parallel(s3Parallel(options));
}

/** Split each uow's text `getResponse.Body` into a uow per line, as `split`. Uows without one pass through. */
export function splitS3Object<U extends { readonly getResponse?: { Body: string } | undefined } & FaultUow>(
  uows: Stream<U>,
  delimiter = '\n',
): Stream<U & { readonly split?: string }> {
  return uows.flatMap((uow) =>
    uow.getResponse ? uow.getResponse.Body.split(delimiter).filter((line) => line.length > 0).map((split) => ({ ...uow, split })) : [uow],
  );
}

/** Head each uow's `headRequest`, adding `headResponse`. */
export function headS3Object(
  options: S3StepOptions = {},
): <U extends { readonly headRequest?: HeadRequest | undefined } & FaultUow>(
  uows: Stream<U>,
) => Stream<U & { readonly headResponse?: HeadObjectCommandOutput }> {
  const connector = new S3Connector(options);
  return requestStep('headRequest', 'headResponse', (r: HeadRequest) => connector.headObject(r), s3Parallel(options));
}

/** One page of each uow's `listRequest`, as `listResponse`. */
export function listObjectsFromS3(
  options: S3StepOptions = {},
): <U extends { readonly listRequest?: ListRequest | undefined } & FaultUow>(
  uows: Stream<U>,
) => Stream<U & { readonly listResponse?: ListObjectsV2CommandOutput }> {
  const connector = new S3Connector(options);
  return requestStep('listRequest', 'listResponse', (r: ListRequest) => connector.listObjects(r), s3Parallel(options));
}

/** Every page of each uow's `listRequest`, emitting a uow per object as `listResponse.Content`. */
export function pageObjectsFromS3(
  options: S3StepOptions = {},
): <U extends { readonly listRequest?: ListRequest | undefined } & FaultUow>(
  uows: Stream<U>,
) => Stream<U & { readonly listResponse?: Omit<ListObjectsV2CommandOutput, 'Contents'> & { Content: _Object } }> {
  const connector = new S3Connector(options);
  type Paged<U> = U & { readonly listResponse?: Omit<ListObjectsV2CommandOutput, 'Contents'> & { Content: _Object } };
  async function* pages<U extends { readonly listRequest?: ListRequest | undefined } & FaultUow>(uow: U, request: ListRequest): AsyncGenerator<Paged<U>> {
    let token = request.ContinuationToken;
    do {
      const listRequest = { ...request, ContinuationToken: token };
      let response: ListObjectsV2CommandOutput;
      try {
        response = await connector.listObjects(listRequest);
      } catch (error) {
        throw new Fault(error, uow);
      }
      const { Contents = [], ...rest } = response;
      for (const Content of Contents) yield { ...uow, listRequest, listResponse: { ...rest, Content } } as Paged<U>;
      token = rest.IsTruncated ? rest.NextContinuationToken : undefined;
    } while (token);
  }
  return <U extends { readonly listRequest?: ListRequest | undefined } & FaultUow>(uows: Stream<U>) =>
    uows.map((uow): AsyncIterable<Paged<U>> | [U] => (uow.listRequest ? pages(uow, uow.listRequest) : [uow])).parallel(s3Parallel(options));
}
