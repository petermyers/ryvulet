import {
  CreateEventSourceMappingCommand,
  DeleteEventSourceMappingCommand,
  InvokeCommand,
  LambdaClient,
  ListEventSourceMappingsCommand,
  UpdateEventSourceMappingCommand,
  type CreateEventSourceMappingCommandInput,
  type CreateEventSourceMappingCommandOutput,
  type DeleteEventSourceMappingCommandInput,
  type DeleteEventSourceMappingCommandOutput,
  type InvokeCommandInput,
  type InvokeCommandOutput,
  type ListEventSourceMappingsCommandInput,
  type ListEventSourceMappingsCommandOutput,
  type UpdateEventSourceMappingCommandInput,
  type UpdateEventSourceMappingCommandOutput,
} from '@aws-sdk/client-lambda';
import { cachedClient, clientConfig, type ClientOptions } from '@ryvulet/core';

/** A request, optionally to another region than the client's (default: env `AWS_REGION`). */
export type Regional<T> = T & { readonly region?: string | undefined };

/** A function to invoke. */
export type InvokeRequest = Regional<InvokeCommandInput>;
/** Event source mappings to list. */
export type ListEventSourceMappingsRequest = Regional<ListEventSourceMappingsCommandInput>;
/** An event source mapping to create. */
export type CreateEventSourceMappingRequest = Regional<CreateEventSourceMappingCommandInput>;
/** An event source mapping to change. */
export type UpdateEventSourceMappingRequest = Regional<UpdateEventSourceMappingCommandInput>;
/** An event source mapping to delete. */
export type DeleteEventSourceMappingRequest = Regional<DeleteEventSourceMappingCommandInput>;

/**
 * A Lambda client. Each request may name a region: the connector keeps a client per region
 * (upstream switched the region of one shared client, a race between concurrent requests).
 */
export class LambdaConnector {
  readonly #config: Record<string, unknown>;

  constructor(options: ClientOptions = {}) {
    this.#config = clientConfig('lambda', options);
  }

  #client(region: string | undefined): LambdaClient {
    const config = region ? { ...this.#config, region } : this.#config;
    return cachedClient('lambda', config, () => new LambdaClient(config));
  }

  /** Invoke a function. */
  invoke({ region, ...input }: InvokeRequest): Promise<InvokeCommandOutput> {
    return this.#client(region).send(new InvokeCommand(input));
  }

  /** List event source mappings. */
  listEventSourceMappings({ region, ...input }: ListEventSourceMappingsRequest): Promise<ListEventSourceMappingsCommandOutput> {
    return this.#client(region).send(new ListEventSourceMappingsCommand(input));
  }

  /** Create an event source mapping. */
  createEventSourceMapping({ region, ...input }: CreateEventSourceMappingRequest): Promise<CreateEventSourceMappingCommandOutput> {
    return this.#client(region).send(new CreateEventSourceMappingCommand(input));
  }

  /** Change an event source mapping (e.g. to enable or disable it). */
  updateEventSourceMapping({ region, ...input }: UpdateEventSourceMappingRequest): Promise<UpdateEventSourceMappingCommandOutput> {
    return this.#client(region).send(new UpdateEventSourceMappingCommand(input));
  }

  /** Delete an event source mapping. */
  deleteEventSourceMapping({ region, ...input }: DeleteEventSourceMappingRequest): Promise<DeleteEventSourceMappingCommandOutput> {
    return this.#client(region).send(new DeleteEventSourceMappingCommand(input));
  }
}
