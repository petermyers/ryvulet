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
export type UpdateRequest = DefaultTable<UpdateCommandInput>;
export type UpdateResponse = Pick<UpdateCommandOutput, 'Attributes'>;
export type PutRequest = DefaultTable<PutCommandInput>;
export type QueryRequest = DefaultTable<QueryCommandInput>;
export type QueryResponse = Pick<QueryCommandOutput, 'Items' | 'LastEvaluatedKey' | 'Count'>;
export type ScanRequest = DefaultTable<ScanCommandInput>;
export type BatchGetRequest = BatchGetCommandInput;
export type BatchGetResponse = Required<Pick<BatchGetCommandOutput, 'Responses'>> & { attempts: number };
