/**
 * DynamoDB requests, in the document client's shape (plain JS values, not DynamoDB JSON).
 * Structurally compatible with `@aws-sdk/lib-dynamodb`'s inputs, without depending on it.
 */

export type Item = Record<string, unknown>;

interface Expressions {
  ExpressionAttributeNames?: Record<string, string>;
  ExpressionAttributeValues?: Record<string, unknown>;
}

export interface UpdateRequest extends Expressions {
  /** Default: the connector's table. */
  TableName?: string;
  Key: Item;
  UpdateExpression: string;
  ConditionExpression?: string;
  ReturnValues?: 'NONE' | 'ALL_OLD' | 'UPDATED_OLD' | 'ALL_NEW' | 'UPDATED_NEW';
}

export interface PutRequest extends Expressions {
  TableName?: string;
  Item: Item;
  ConditionExpression?: string;
}

export interface QueryRequest extends Expressions {
  TableName?: string;
  IndexName?: string;
  KeyConditionExpression: string;
  FilterExpression?: string;
  ProjectionExpression?: string;
  Limit?: number;
  ScanIndexForward?: boolean;
  ConsistentRead?: boolean;
  ExclusiveStartKey?: Item;
}

export interface ScanRequest extends Expressions {
  TableName?: string;
  IndexName?: string;
  FilterExpression?: string;
  ProjectionExpression?: string;
  Limit?: number;
  Segment?: number;
  TotalSegments?: number;
  ExclusiveStartKey?: Item;
}

export interface BatchGetRequest {
  RequestItems: Record<string, { Keys: Item[]; ProjectionExpression?: string; ExpressionAttributeNames?: Record<string, string> }>;
}

export interface QueryResponse {
  Items?: Item[];
  LastEvaluatedKey?: Item;
  Count?: number;
}

export interface BatchGetResponse {
  Responses: Record<string, Item[]>;
  UnprocessedKeys?: BatchGetRequest['RequestItems'];
}
