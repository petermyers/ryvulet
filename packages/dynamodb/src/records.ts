/**
 * The Lambda event shapes this package reads: only the fields used, plus an index
 * signature for the rest, so the real events (and @types/aws-lambda's types) fit.
 */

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

/** A DynamoDB stream record, as Lambda delivers it. */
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
/** The Lambda event for a DynamoDB stream. */
export interface DynamoDBStreamEvent {
  Records: DynamoDBStreamRecord[];
}
