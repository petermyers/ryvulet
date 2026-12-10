/** A record of a Firehose data transformation invocation. */
export interface FirehoseRecord {
  recordId: string;
  /** Base64. */
  data: string;
  approximateArrivalTimestamp?: number;
  [key: string]: unknown;
}

/** The Lambda event for a Firehose data transformation. */
export interface FirehoseTransformationEvent {
  invocationId: string;
  deliveryStreamArn: string;
  region?: string;
  records: FirehoseRecord[];
}

/** Dynamic partitioning keys, and anything else Firehose takes as record metadata. */
export interface FirehoseMetadata {
  partitionKeys?: Record<string, string>;
  [key: string]: unknown;
}

/** One record's result in the transformation's answer. */
export interface FirehoseResultRecord {
  recordId: string;
  result: 'Ok' | 'Dropped' | 'ProcessingFailed';
  /** Base64. */
  data: string;
  metadata?: FirehoseMetadata;
}

/** What a transformation answers Firehose: a result for every record it was given. */
export interface FirehoseTransformationResult {
  records: FirehoseResultRecord[];
}
