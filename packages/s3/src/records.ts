/** An S3 event notification record (only the fields used, plus the rest). */
export interface S3EventRecord {
  eventSource?: string;
  awsRegion?: string;
  s3: {
    bucket: { name: string; [key: string]: unknown };
    object: { key: string; size?: number; [key: string]: unknown };
    [key: string]: unknown;
  };
  [key: string]: unknown;
}

/** An S3 event notification: a Lambda event, or the message S3 publishes to SNS. */
export interface S3Event {
  Records: S3EventRecord[];
}

/** An SQS message carrying an SNS notification of an S3 event (S3 → SNS → SQS → Lambda). */
export interface SqsSnsS3Message {
  messageId?: string;
  body: string;
  [key: string]: unknown;
}

/** The Lambda event for {@link fromS3Event}. */
export interface SqsSnsS3Event {
  Records: SqsSnsS3Message[];
}

/** The record of a uow from {@link fromS3Event}: each layer of the notification. */
export interface SqsSnsS3Record {
  sqs: SqsSnsS3Message;
  sns: { Message: string; [key: string]: unknown };
  s3: S3EventRecord;
}
