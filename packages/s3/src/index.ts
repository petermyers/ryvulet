export { s3ClaimCheck, claimCheckKey, type S3ClaimCheckOptions } from './claimcheck.ts';
export {
  S3Connector,
  type CopyRequest,
  type DeleteRequest,
  type GetRequest,
  type GetResponse,
  type HeadRequest,
  type ListRequest,
  type PutRequest,
  type S3ConnectorOptions,
} from './connector.ts';
export { materializeS3, s3, type MaterializeS3Rule } from './flavors/materializeS3.ts';
export {
  getObjectFromS3,
  getObjectFromS3AsByteArray,
  getObjectFromS3AsStream,
  headS3Object,
  listObjectsFromS3,
  pageObjectsFromS3,
  splitS3Object,
} from './queries.ts';
export type * from './records.ts';
export { copyS3Object, deleteObjectFromS3, putObjectToS3, s3Parallel, type S3StepOptions } from './sinks.ts';
export { fromS3, fromS3Event, fromSqsSnsS3, toS3Records, toSqsSnsS3Records, type FromS3EventOptions } from './source.ts';
