/**
 * The Lambda event shapes this package reads: only the fields used, plus an index
 * signature for the rest, so the real events (and @types/aws-lambda's types) fit.
 */

export interface SqsRecord {
  messageId: string;
  body: string;
  attributes?: Record<string, string | undefined>;
  awsRegion?: string;
  [key: string]: unknown;
}
/** The Lambda event for an SQS queue. */
export interface SqsEvent {
  Records: SqsRecord[];
}
