import type {
  BatchGetRequest,
  BatchGetResponse,
  Item,
  PutRequest,
  QueryRequest,
  QueryResponse,
  ScanRequest,
  UpdateRequest,
} from '../aws/dynamodb-types.ts';
import { cachedClient, clientConfig, type ClientOptions } from './client.ts';
import { backoff } from './retry.ts';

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

type Send = (command: unknown) => Promise<unknown>;
type Lib = typeof import('@aws-sdk/lib-dynamodb');

/** A DynamoDB document client for one table. The AWS SDK is loaded on first use. */
export class DynamoDBConnector {
  readonly tableName: string | undefined;
  readonly #options: DynamoDBConnectorOptions;
  #client: Promise<{ send: Send; lib: Lib }> | undefined;

  constructor(options: DynamoDBConnectorOptions = {}) {
    this.#options = options;
    this.tableName = options.tableName ?? process.env['ENTITY_TABLE_NAME'] ?? process.env['EVENT_TABLE_NAME'];
  }

  /** Update an item. Resolves `{}` if the condition failed (stale), unless `throwConditionFailure`. */
  async update(request: UpdateRequest): Promise<{ Attributes?: Item }> {
    try {
      return (await this.#send('UpdateCommand', { TableName: this.tableName, ...request })) as { Attributes?: Item };
    } catch (error) {
      if ((error as { name?: string }).name === 'ConditionalCheckFailedException' && !this.#options.throwConditionFailure) {
        return {};
      }
      throw error;
    }
  }

  put(request: PutRequest): Promise<unknown> {
    return this.#send('PutCommand', { TableName: this.tableName, ...request });
  }

  /** One page of a query. */
  async queryPage(request: QueryRequest): Promise<QueryResponse> {
    return (await this.#send('QueryCommand', { TableName: this.tableName, ...request })) as QueryResponse;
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

  async scan(request: ScanRequest = {}): Promise<QueryResponse> {
    return (await this.#send('ScanCommand', { TableName: this.tableName, ...request })) as QueryResponse;
  }

  /** Get items by key, retrying unprocessed keys with backoff; responses are combined. */
  async batchGet(request: BatchGetRequest): Promise<BatchGetResponse & { attempts: number }> {
    const { maxRetries, retryWait } = this.#options.retryConfig ?? {
      maxRetries: Number(process.env['BATCH_MAX_RETRIES']) || 8,
      retryWait: Number(process.env['BATCH_RETRY_WAIT']) || 100,
    };
    const responses: Record<string, Item[]> = {};
    let items = request.RequestItems;
    for (let attempt = 0; ; attempt++) {
      if (attempt > 0) await backoff(retryWait, attempt);
      const response = (await this.#send('BatchGetCommand', { RequestItems: items })) as Partial<BatchGetResponse>;
      for (const [table, found] of Object.entries(response.Responses ?? {})) (responses[table] ??= []).push(...found);
      const unprocessed = response.UnprocessedKeys ?? {};
      if (Object.keys(unprocessed).length === 0) return { Responses: responses, attempts: attempt + 1 };
      if (attempt >= maxRetries) throw new Error(`Failed batch requests: ${JSON.stringify(unprocessed)}`);
      items = unprocessed;
    }
  }

  async #send(command: 'UpdateCommand' | 'PutCommand' | 'QueryCommand' | 'ScanCommand' | 'BatchGetCommand', input: object): Promise<unknown> {
    const { send, lib } = await (this.#client ??= this.#connect());
    const Command = lib[command] as unknown as new (input: object) => unknown;
    return send(new Command(input));
  }

  #connect(): Promise<{ send: Send; lib: Lib }> {
    const config = clientConfig('dynamodb', this.#options);
    const marshallOptions = {
      removeUndefinedValues: this.#options.removeUndefinedValues ?? true,
      convertEmptyValues: this.#options.convertEmptyValues ?? false,
    };
    return cachedClient('dynamodb', { ...config, marshallOptions }, async () => {
      const [{ DynamoDBClient }, lib] = await Promise.all([import('@aws-sdk/client-dynamodb'), import('@aws-sdk/lib-dynamodb')]);
      const client = lib.DynamoDBDocumentClient.from(new DynamoDBClient(config), { marshallOptions });
      return { send: (command: unknown) => client.send(command as never), lib };
    });
  }
}
