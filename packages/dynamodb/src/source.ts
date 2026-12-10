import { strop, type Stream } from 'strop';
import { marshall, unmarshall } from '@aws-sdk/util-dynamodb';
import type { AttributeValue, DynamoDBStreamEvent, DynamoDBStreamRecord } from './records.ts';
import { decode, faulty, validate, type EventEnvelope, type SourceUow, type StandardSchemaV1 } from '@ryvulet/core';

/** A change event: `raw` holds the item's images before and after. */
export interface ChangeEvent extends EventEnvelope {
  partitionKey: string;
  tags: { region: string };
  raw: { new?: Record<string, unknown>; old?: Record<string, unknown> };
}

/** Options for {@link fromDynamodb}. */
export interface FromDynamodbOptions {
  /** Partition key attribute (default `pk`). */
  pkFn?: string;
  /** Sort key attribute, the fallback for the event type prefix (default `sk`). */
  skFn?: string;
  /** Attribute holding the entity name, the event type prefix (default `discriminator`). */
  discriminatorFn?: string;
  /** A fixed event type prefix instead. */
  eventTypePrefix?: string;
  /** Drop REMOVE events caused by TTL expiry (default false). */
  ignoreTtlExpiredEvents?: boolean;
  /** Global tables: only process changes made in this region (default true). */
  ignoreReplicas?: boolean;
  /** Use the stream's approximate creation time rather than the item's `timestamp` (default false). */
  preferApproximateTimestamp?: boolean;
  /**
   * Schemas for the table's items, by entity (the event type prefix, e.g. `thing` for
   * `thing-created`). Each change's `new` and `old` images are validated against their
   * entity's schema, and replaced with its output; a change whose image doesn't match is a
   * fault. Entities without a schema aren't validated.
   */
  schemas?: Readonly<Record<string, StandardSchemaV1>>;
}

/**
 * A change event per DynamoDB stream record, typed `<entity>-created|updated|deleted|undeleted`
 * (the entity from the item's discriminator, else its sort key). An item with `deleted: true`
 * is reported as deleted; clearing it as undeleted.
 */
export function fromDynamodb(
  event: DynamoDBStreamEvent,
  options: FromDynamodbOptions = {},
): Stream<SourceUow<ChangeEvent, DynamoDBStreamRecord>> {
  const {
    pkFn = 'pk',
    skFn = 'sk',
    discriminatorFn = 'discriminator',
    eventTypePrefix,
    ignoreTtlExpiredEvents = false,
    ignoreReplicas = true,
    preferApproximateTimestamp = false,
    schemas,
  } = options;
  const changes = strop(event.Records)
    .filter((record) => !ignoreReplicas || isLocalChange(record))
    .filter((record) => !isGlobalTableExtraModify(record))
    .filter((record) => !ignoreTtlExpiredEvents || !isTtlExpiry(record))
    .map((record) =>
      decode(record, () => {
        const { Keys, NewImage, OldImage } = record.dynamodb;
        const prefix = eventTypePrefix ?? entityName(record, discriminatorFn, skFn);
        return {
          id: record.eventID,
          type: `${prefix}-${changeKind(record)}`,
          partitionKey: string(Keys[pkFn], pkFn),
          timestamp: timestampOf(record, preferApproximateTimestamp),
          tags: { region: record.awsRegion ?? '' },
          raw: {
            ...(NewImage ? { new: unmarshall(sdk(NewImage)) } : {}),
            ...(OldImage ? { old: unmarshall(sdk(OldImage)) } : {}),
          },
        } satisfies ChangeEvent;
      }) as SourceUow<ChangeEvent, DynamoDBStreamRecord>,
    );
  return schemas ? validateImages(changes, schemas) : changes;
}

/** Each change with its images validated against its entity's schema, if it has one. */
function validateImages(
  changes: Stream<SourceUow<ChangeEvent, DynamoDBStreamRecord>>,
  schemas: Readonly<Record<string, StandardSchemaV1>>,
): Stream<SourceUow<ChangeEvent, DynamoDBStreamRecord>> {
  return changes
    .map((uow) =>
      faulty(uow, async () => {
        const { event } = uow;
        const entity = event.type.slice(0, event.type.lastIndexOf('-'));
        const schema = schemas[entity];
        if (!schema) return uow;
        const check = async (img: Record<string, unknown>, which: string) =>
          (await validate(schema, img, `The ${which} image of ${event.id} (${event.type})`)) as Record<string, unknown>;
        const raw = {
          ...(event.raw.new ? { new: await check(event.raw.new, 'new') } : {}),
          ...(event.raw.old ? { old: await check(event.raw.old, 'old') } : {}),
        };
        return { ...uow, event: { ...event, raw } };
      }),
    )
    .parallel(8);
}

function image(record: DynamoDBStreamRecord): Record<string, AttributeValue> {
  const img = record.dynamodb.NewImage ?? record.dynamodb.OldImage;
  if (!img) throw new TypeError('A DynamoDB stream record needs a NewImage or OldImage (use NEW_AND_OLD_IMAGES)');
  return img;
}

function string(value: AttributeValue | undefined, name: string): string {
  if (value && 'S' in value) return value.S;
  if (value && 'N' in value) return value.N;
  throw new TypeError(`Expected a string attribute "${name}"`);
}

function entityName(record: DynamoDBStreamRecord, discriminatorFn: string, skFn: string): string {
  const img = image(record);
  return string(img[discriminatorFn] ?? img[skFn], discriminatorFn).toLowerCase();
}

function isTrue(value: AttributeValue | undefined): boolean {
  return value !== undefined && 'BOOL' in value && value.BOOL;
}

function changeKind(record: DynamoDBStreamRecord): 'created' | 'updated' | 'deleted' | 'undeleted' {
  const kind = ({ INSERT: 'created', MODIFY: 'updated', REMOVE: 'deleted' } as const)[record.eventName];
  if (kind === 'deleted') return kind;
  const { NewImage, OldImage } = record.dynamodb;
  if (isTrue(NewImage?.['deleted'])) return 'deleted';
  if (isTrue(OldImage?.['deleted'])) return 'undeleted';
  return kind;
}

function timestampOf(record: DynamoDBStreamRecord, preferApproximate: boolean): number {
  const approximate = (record.dynamodb.ApproximateCreationDateTime ?? 0) * 1000;
  if (preferApproximate) return approximate;
  const ts = record.dynamodb.NewImage?.['timestamp'];
  return (ts && 'N' in ts && Number.parseInt(ts.N, 10)) || approximate;
}

/** Global tables: was this change made in this region? */
function isLocalChange(record: DynamoDBStreamRecord): boolean {
  const img = image(record);
  const region = img['awsregion'] ?? img['aws:rep:updateregion'];
  if (!region || !('S' in region)) return true;
  return region.S === process.env['AWS_REGION'];
}

/** Global tables emit an extra MODIFY when they add their replication metadata. */
function isGlobalTableExtraModify(record: DynamoDBStreamRecord): boolean {
  const { NewImage, OldImage } = record.dynamodb;
  if (!NewImage || !OldImage) return false;
  if (NewImage['awsregion'] && !OldImage['awsregion'] && !OldImage['aws:rep:updateregion']) return true;
  return Boolean(NewImage['aws:rep:updateregion'] && !OldImage['aws:rep:updateregion']);
}

function isTtlExpiry(record: DynamoDBStreamRecord): boolean {
  if (record.eventName !== 'REMOVE') return false;
  const { userIdentity } = record;
  if (userIdentity) return userIdentity.type === 'Service' && userIdentity.principalId === 'dynamodb.amazonaws.com';
  const ttl = record.dynamodb.OldImage?.['ttl'];
  return ttl !== undefined && 'N' in ttl && Number(ttl.N) <= (record.dynamodb.ApproximateCreationDateTime ?? 0);
}

/** Test helper: a DynamoDB stream Lambda event for item changes. */
export function toDynamodbRecords(
  changes: ReadonlyArray<{
    timestamp: number;
    keys: Record<string, unknown>;
    newImage?: Record<string, unknown>;
    oldImage?: Record<string, unknown>;
    ttlDelete?: boolean;
  }>,
): DynamoDBStreamEvent {
  return {
    Records: changes.map((c, i) => ({
      eventID: `${i}`,
      eventName: !c.oldImage ? 'INSERT' : !c.newImage ? 'REMOVE' : 'MODIFY',
      eventSource: 'aws:dynamodb',
      awsRegion: (c.newImage?.['awsregion'] as string | undefined) ?? process.env['AWS_REGION'] ?? 'us-west-2',
      dynamodb: {
        ApproximateCreationDateTime: c.timestamp,
        Keys: stream(marshall(c.keys, MARSHALL)),
        ...(c.newImage ? { NewImage: stream(marshall(c.newImage, MARSHALL)) } : {}),
        ...(c.oldImage ? { OldImage: stream(marshall(c.oldImage, MARSHALL)) } : {}),
        SequenceNumber: `${i}`,
        StreamViewType: 'NEW_AND_OLD_IMAGES',
      },
      ...(c.ttlDelete ? { userIdentity: { principalId: 'dynamodb.amazonaws.com', type: 'Service' } } : {}),
    })),
  };
}

const MARSHALL = { removeUndefinedValues: true };

type SdkItem = Parameters<typeof unmarshall>[0];

/**
 * Stream records hold binary values base64 encoded, where the SDK's `AttributeValue` has
 * bytes; `unmarshall` passes them through either way.
 */
function sdk(image: Record<string, AttributeValue>): SdkItem {
  return image as SdkItem;
}

function stream(item: SdkItem): Record<string, AttributeValue> {
  return item as Record<string, AttributeValue>;
}
