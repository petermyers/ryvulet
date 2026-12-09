export { DynamoDBConnector, type DynamoDBConnectorOptions } from './connector.ts';
export { dynamodb } from './flavors/index.ts';
export { materialize, type MaterializeRule } from './flavors/materialize.ts';
export { marshall, marshallValue, unmarshall, unmarshallValue } from './json.ts';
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
