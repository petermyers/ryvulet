import { DynamoDBClient } from '@aws-sdk/client-dynamodb';
import {
  BatchGetCommand,
  DynamoDBDocumentClient,
  PutCommand,
  QueryCommand,
  ScanCommand,
  UpdateCommand,
  type PutCommandOutput,
} from '@aws-sdk/lib-dynamodb';
import { backoff, cachedClient, clientConfig, type ClientOptions } from '@ryvulet/core';
import type {
  BatchGetRequest,
  BatchGetResponse,
  Item,
  PutRequest,
  QueryRequest,
  QueryResponse,
  ScanRequest,
  UpdateRequest,
  UpdateResponse,
} from './requests.ts';

/** Options for {@link DynamoDBConnector}, and for the sinks, queries and flavors that use one. */
export interface DynamoDBConnectorOptions extends ClientOptions {
  /** Default table (default: env `ENTITY_TABLE_NAME`, else `EVENT_TABLE_NAME`). */
  tableName?: string;
  /** Remove `undefined` values from items (default true). */
  removeUndefinedValues?: boolean;
  convertEmptyValues?: boolean;
  /** Throw on a failed update condition instead of resolving `{}` (default false). */
  throwConditionFailure?: boolean;
  /** Retries for unprocessed batch keys (default: env `BATCH_MAX_RETRIES` or 8, `BATCH_RETRY_WAIT` or 100 ms). */
  retryConfig?: { maxRetries: number; retryWait: number };
}

/** A DynamoDB document client with a default table. */
export class DynamoDBConnector {
  readonly #options: DynamoDBConnectorOptions;
  readonly #tableEnv: readonly string[];
  readonly #client: DynamoDBDocumentClient;

  /**
   * `tableEnv`: the environment variables to take the default table from, in order, when
   * `options.tableName` is not given. They are read at each request.
   */
  constructor(options: DynamoDBConnectorOptions = {}, tableEnv: readonly string[] = ['ENTITY_TABLE_NAME', 'EVENT_TABLE_NAME']) {
    this.#options = options;
    this.#tableEnv = tableEnv;
    const config = clientConfig('dynamodb', options);
    const marshallOptions = {
      removeUndefinedValues: options.removeUndefinedValues ?? true,
      convertEmptyValues: options.convertEmptyValues ?? false,
    };
    this.#client = cachedClient('dynamodb', { ...config, marshallOptions }, () =>
      DynamoDBDocumentClient.from(new DynamoDBClient(config), { marshallOptions }),
    );
  }

  /** The default table. */
  get tableName(): string | undefined {
    return this.#options.tableName ?? this.#tableEnv.map((name) => process.env[name]).find((v) => v !== undefined);
  }

  /** Update an item. Resolves `{}` if the condition failed (stale), unless `throwConditionFailure`. */
  async update(request: UpdateRequest): Promise<UpdateResponse> {
    try {
      const { Attributes } = await this.#client.send(new UpdateCommand(this.#table(request)));
      return Attributes ? { Attributes } : {};
    } catch (error) {
      if ((error as { name?: string }).name === 'ConditionalCheckFailedException' && !this.#options.throwConditionFailure) {
        return {};
      }
      throw error;
    }
  }

  put(request: PutRequest): Promise<PutCommandOutput> {
    return this.#client.send(new PutCommand(this.#table(request)));
  }

  /** One page of a query. */
  queryPage(request: QueryRequest): Promise<QueryResponse> {
    return this.#client.send(new QueryCommand(this.#table(request)));
  }

  /** Every item a query matches (following pages until `Limit` items or the end). */
  async queryAll(request: QueryRequest): Promise<Item[]> {
    const items: Item[] = [];
    let cursor: Item | undefined;
    do {
      const page = await this.queryPage({ ...request, ...(cursor ? { ExclusiveStartKey: cursor } : {}) });
      items.push(...(page.Items ?? []));
      cursor = page.LastEvaluatedKey && (!request.Limit || items.length < request.Limit) ? page.LastEvaluatedKey : undefined;
    } while (cursor);
    return items;
  }

  scan(request: ScanRequest = {}): Promise<QueryResponse> {
    return this.#client.send(new ScanCommand(this.#table(request)));
  }

  /** Get items by key, retrying unprocessed keys with backoff; responses are combined. */
  async batchGet(request: BatchGetRequest): Promise<BatchGetResponse> {
    const { maxRetries, retryWait } = this.#options.retryConfig ?? {
      maxRetries: Number(process.env['BATCH_MAX_RETRIES']) || 8,
      retryWait: Number(process.env['BATCH_RETRY_WAIT']) || 100,
    };
    const responses: Record<string, Item[]> = {};
    let input = request;
    for (let attempt = 0; ; attempt++) {
      if (attempt > 0) await backoff(retryWait, attempt);
      const response = await this.#client.send(new BatchGetCommand(input));
      for (const [table, found] of Object.entries(response.Responses ?? {})) (responses[table] ??= []).push(...found);
      const unprocessed = response.UnprocessedKeys ?? {};
      if (Object.keys(unprocessed).length === 0) return { Responses: responses, attempts: attempt + 1 };
      if (attempt >= maxRetries) throw new Error(`Failed batch requests: ${JSON.stringify(unprocessed)}`);
      input = { ...request, RequestItems: unprocessed };
    }
  }

  #table<T extends { TableName?: string }>(request: T): T & { TableName: string | undefined } {
    return { ...request, TableName: request.TableName ?? this.tableName };
  }
}
