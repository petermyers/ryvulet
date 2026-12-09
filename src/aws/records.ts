/**
 * The Lambda event shapes the sources read: only the fields tributary uses, plus an
 * index signature for the rest, so the real events (and @types/aws-lambda's types) fit.
 */

export interface KinesisStreamRecord {
  eventID: string;
  eventSource?: string;
  awsRegion?: string;
  kinesis: {
    data: string; // base64
    sequenceNumber: string;
    partitionKey?: string;
    approximateArrivalTimestamp?: number;
    [key: string]: unknown;
  };
  [key: string]: unknown;
}
export interface KinesisStreamEvent {
  Records: KinesisStreamRecord[];
}

export interface SqsRecord {
  messageId: string;
  body: string;
  attributes?: Record<string, string | undefined>;
  awsRegion?: string;
  [key: string]: unknown;
}
export interface SqsEvent {
  Records: SqsRecord[];
}

/** A DynamoDB attribute value (DynamoDB JSON). */
export type AttributeValue =
  | { S: string }
  | { N: string }
  | { B: Uint8Array | string }
  | { BOOL: boolean }
  | { NULL: true }
  | { M: Record<string, AttributeValue> }
  | { L: AttributeValue[] }
  | { SS: string[] }
  | { NS: string[] }
  | { BS: Array<Uint8Array | string> };

export interface DynamoDBStreamRecord {
  eventID: string;
  eventName: 'INSERT' | 'MODIFY' | 'REMOVE';
  awsRegion?: string;
  userIdentity?: { type?: string; principalId?: string };
  dynamodb: {
    ApproximateCreationDateTime?: number; // seconds
    Keys: Record<string, AttributeValue>;
    NewImage?: Record<string, AttributeValue>;
    OldImage?: Record<string, AttributeValue>;
    SequenceNumber?: string;
    [key: string]: unknown;
  };
  [key: string]: unknown;
}
export interface DynamoDBStreamEvent {
  Records: DynamoDBStreamRecord[];
}

export interface EventBridgeEvent<D = Record<string, unknown>> {
  'id': string;
  'detail-type': string;
  'source': string;
  'region'?: string;
  'detail': D;
  [key: string]: unknown;
}
