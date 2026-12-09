import type {
  BatchGetCommandInput,
  BatchGetCommandOutput,
  PutCommandInput,
  QueryCommandInput,
  QueryCommandOutput,
  ScanCommandInput,
  UpdateCommandInput,
  UpdateCommandOutput,
} from '@aws-sdk/lib-dynamodb';
import type { NativeAttributeValue } from '@aws-sdk/util-dynamodb';

/**
 * DynamoDB document client requests (`@aws-sdk/lib-dynamodb` inputs: plain values, not
 * DynamoDB JSON). `TableName` is optional and defaults to the connector's table.
 */
type DefaultTable<T extends { TableName: string | undefined }> = Omit<T, 'TableName'> & { TableName?: string };

/** An item (or key) as plain values. */
export type Item = Record<string, NativeAttributeValue>;
/** An update (`UpdateCommandInput`). */
export type UpdateRequest = DefaultTable<UpdateCommandInput>;
/** What an update returns: the item after it (`{}` if its condition failed). */
export type UpdateResponse = Pick<UpdateCommandOutput, 'Attributes'>;
/** A put (`PutCommandInput`). */
export type PutRequest = DefaultTable<PutCommandInput>;
/** A query (`QueryCommandInput`). */
export type QueryRequest = DefaultTable<QueryCommandInput>;
/** A page of query or scan results. */
export type QueryResponse = Pick<QueryCommandOutput, 'Items' | 'LastEvaluatedKey' | 'Count'>;
/** A scan (`ScanCommandInput`). */
export type ScanRequest = DefaultTable<ScanCommandInput>;
/** A batch get (`BatchGetCommandInput`). */
export type BatchGetRequest = BatchGetCommandInput;
/** The items a batch get found, by table, over every attempt. */
export type BatchGetResponse = Required<Pick<BatchGetCommandOutput, 'Responses'>> & { attempts: number };
