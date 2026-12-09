/**
 * The Lambda event shapes this package reads: only the fields used, plus an index
 * signature for the rest, so the real events (and @types/aws-lambda's types) fit.
 */

export interface EventBridgeEvent<D = Record<string, unknown>> {
  'id': string;
  'detail-type': string;
  'source': string;
  'region'?: string;
  'detail': D;
  [key: string]: unknown;
}
