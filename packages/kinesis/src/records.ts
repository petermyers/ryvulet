/**
 * The Lambda event shapes this package reads: only the fields used, plus an index
 * signature for the rest, so the real events (and @types/aws-lambda's types) fit.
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
/** The Lambda event for a Kinesis stream. */
export interface KinesisStreamEvent {
  Records: KinesisStreamRecord[];
}
