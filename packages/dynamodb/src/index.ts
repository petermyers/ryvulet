export { DynamoDBConnector, type DynamoDBConnectorOptions } from './connector.ts';
export { dynamodb } from './flavors/index.ts';
export { cdc, type CdcRule } from './flavors/cdc.ts';
export { collect, sequenceNumberOf, type CollectRule } from './flavors/collect.ts';
export type { CollectedItem, CollectedMeta, CorrelationItem } from './flavors/collected.ts';
export { correlate, type CorrelateRule } from './flavors/correlate.ts';
export { evaluate, type EmitTemplate, type EvaluateRule } from './flavors/evaluate.ts';
export { expired, type ExpiredOptions } from './flavors/expired.ts';
export { job, type JobRule } from './flavors/job.ts';
export { materialize, type MaterializeRule } from './flavors/materialize.ts';
export { update, type UpdateRule } from './flavors/update.ts';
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
export { ttl, ttlOf, type TtlOption } from './ttl.ts';
export { fromDynamodb, toDynamodbRecords, type ChangeEvent, type FromDynamodbOptions } from './source.ts';
