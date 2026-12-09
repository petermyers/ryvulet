import {
  CopyObjectCommand,
  DeleteObjectCommand,
  GetObjectCommand,
  HeadObjectCommand,
  ListObjectsV2Command,
  PutObjectCommand,
  S3Client,
  type CopyObjectCommandInput,
  type CopyObjectCommandOutput,
  type DeleteObjectCommandInput,
  type DeleteObjectCommandOutput,
  type GetObjectCommandInput,
  type GetObjectCommandOutput,
  type HeadObjectCommandInput,
  type HeadObjectCommandOutput,
  type ListObjectsV2CommandInput,
  type ListObjectsV2CommandOutput,
  type PutObjectCommandInput,
  type PutObjectCommandOutput,
} from '@aws-sdk/client-s3';
import { cachedClient, clientConfig, type ClientOptions } from '@ryvulet/core';

/** Options for {@link S3Connector}. */
export interface S3ConnectorOptions extends ClientOptions {
  /** Default: env `BUCKET_NAME`, read at each request. */
  bucketName?: string;
}

/** `T` with `Bucket` optional: it defaults to the connector's bucket. */
type DefaultBucket<T extends { Bucket: string | undefined }> = Omit<T, 'Bucket'> & { Bucket?: string | undefined };

/** A get (`GetObjectCommandInput`). */
export type GetRequest = DefaultBucket<GetObjectCommandInput>;
/** A put (`PutObjectCommandInput`). */
export type PutRequest = DefaultBucket<PutObjectCommandInput>;
/** A delete (`DeleteObjectCommandInput`). */
export type DeleteRequest = DefaultBucket<DeleteObjectCommandInput>;
/** A copy (`CopyObjectCommandInput`). */
export type CopyRequest = DefaultBucket<CopyObjectCommandInput>;
/** A head (`HeadObjectCommandInput`). */
export type HeadRequest = DefaultBucket<HeadObjectCommandInput>;
/** A listing (`ListObjectsV2CommandInput`). */
export type ListRequest = DefaultBucket<ListObjectsV2CommandInput>;
/** A got object, its body read as text. */
export type GetResponse = Omit<GetObjectCommandOutput, 'Body'> & { Body: string };

/** An S3 client with a default bucket. */
export class S3Connector {
  readonly #bucketName: string | undefined;
  readonly #client: S3Client;

  constructor(options: S3ConnectorOptions = {}) {
    this.#bucketName = options.bucketName;
    const config = clientConfig('s3', options);
    this.#client = cachedClient('s3', config, () => new S3Client(config));
  }

  /** The default bucket. */
  get bucketName(): string | undefined {
    return this.#bucketName ?? process.env['BUCKET_NAME'];
  }

  /** Get an object, its body as text. */
  async getObject(request: GetRequest): Promise<GetResponse> {
    const response = await this.#client.send(new GetObjectCommand(this.#bucket(request)));
    return { ...response, Body: (await response.Body?.transformToString()) ?? '' };
  }

  /** Get an object, its body as bytes. */
  async getObjectAsByteArray(request: GetRequest): Promise<Omit<GetObjectCommandOutput, 'Body'> & { Body: Uint8Array }> {
    const response = await this.#client.send(new GetObjectCommand(this.#bucket(request)));
    return { ...response, Body: (await response.Body?.transformToByteArray()) ?? new Uint8Array() };
  }

  /** Get an object, its body as a web stream (read it once). */
  async getObjectStream(request: GetRequest): Promise<ReadableStream<Uint8Array>> {
    const response = await this.#client.send(new GetObjectCommand(this.#bucket(request)));
    if (!response.Body) throw new Error(`No body for s3://${String(request.Bucket ?? this.bucketName)}/${request.Key}`);
    return response.Body.transformToWebStream();
  }

  async putObject(request: PutRequest): Promise<PutObjectCommandOutput> {
    return this.#client.send(new PutObjectCommand(this.#bucket(request)));
  }

  async deleteObject(request: DeleteRequest): Promise<DeleteObjectCommandOutput> {
    return this.#client.send(new DeleteObjectCommand(this.#bucket(request)));
  }

  async copyObject(request: CopyRequest): Promise<CopyObjectCommandOutput> {
    return this.#client.send(new CopyObjectCommand(this.#bucket(request)));
  }

  async headObject(request: HeadRequest): Promise<HeadObjectCommandOutput> {
    return this.#client.send(new HeadObjectCommand(this.#bucket(request)));
  }

  /** One page of a listing. */
  async listObjects(request: ListRequest = {}): Promise<ListObjectsV2CommandOutput> {
    return this.#client.send(new ListObjectsV2Command(this.#bucket(request)));
  }

  #bucket<T extends { Bucket?: string | undefined }>(request: T): T & { Bucket: string } {
    const Bucket = request.Bucket ?? this.bucketName;
    if (!Bucket) throw new Error('No bucket: pass bucketName, set BUCKET_NAME, or give the request a Bucket');
    return { ...request, Bucket };
  }
}
