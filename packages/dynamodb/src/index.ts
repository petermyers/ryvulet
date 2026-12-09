export { DynamoDBConnector, type DynamoDBConnectorOptions } from './connector.ts';
export { dynamodb } from './flavors/index.ts';
export { materialize, type MaterializeRule } from './flavors/materialize.ts';
export {
  batchGetDynamoDB,
  queryAllDynamoDB,
  querySplitDynamoDB,
  scanSplitDynamoDB,
  toGetRequest,
  toIndexQueryRequest,
  toPkQueryRequest,
  type DynamoDBQueryOptions,
  type SplitResponse,
} from './queries.ts';
export type * from './records.ts';
export type * from './requests.ts';
export {
  pkCondition,
  putDynamoDB,
  timestampCondition,
  updateDynamoDB,
  updateExpression,
  type DynamoDBSinkOptions,
  type UpdateUow,
} from './sinks.ts';
export { fromDynamodb, toDynamodbRecords, type ChangeEvent, type FromDynamodbOptions } from './source.ts';
