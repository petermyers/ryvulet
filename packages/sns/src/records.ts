/** An SNS notification record, as Lambda delivers it (only the fields used, plus the rest). */
export interface SnsRecord {
  EventSource?: string;
  Sns: {
    MessageId: string;
    Message: string;
    Subject?: string | null;
    MessageAttributes?: Record<string, { Type: string; Value: string }>;
    TopicArn?: string;
    [key: string]: unknown;
  };
  [key: string]: unknown;
}

/** The Lambda event for an SNS topic. */
export interface SnsEvent {
  Records: SnsRecord[];
}
