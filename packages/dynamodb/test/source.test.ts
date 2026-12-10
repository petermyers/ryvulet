// Ported from aws-lambda-stream test/unit/from/dynamodb.test.js
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { fromDynamodb, toDynamodbRecords } from '../src/index.ts';
import { z } from 'zod';
import { Fault } from '@ryvulet/core';

// upstream's `ttl` util (src/utils/time.js): epoch seconds `days` after `start` (ms)
const ttl = (start: number, days: number): number => Math.floor(start / 1000) + 60 * 60 * 24 * days;

describe('from/dynamodb', () => {
  // upstream runs its tests with AWS_REGION=us-west-2 and NODE_ENV=test
  beforeEach(() => {
    vi.stubEnv('AWS_REGION', 'us-west-2');
    vi.stubEnv('NODE_ENV', 'test');
  });
  afterEach(() => {
    vi.unstubAllEnvs();
  });

  // Note: upstream sets `OldImage`/`NewImage` and `raw.new`/`raw.old` to undefined when the image
  // is absent; ryvulet omits those keys. `toEqual` treats the two the same.

  it('should parse INSERT record', async () => {
    const events = toDynamodbRecords([
      {
        timestamp: 1572832690,
        keys: { pk: '1', sk: 'thing' },
        newImage: {
          pk: '1',
          sk: 'thing',
          discriminator: 'thing',
          name: 'n1',
          // insert in the current region will not have the awsregion field
        },
      },
      // dynamodb stream emits an extra update event as it adorns the 'aws:rep' global table metadata
      // so this extra event should be skipped
      {
        timestamp: 1572832690,
        keys: { pk: '1', sk: 'thing' },
        newImage: { pk: '1', sk: 'thing', discriminator: 'thing', name: 'n1', awsregion: 'us-west-2' },
        oldImage: {
          pk: '1',
          sk: 'thing',
          discriminator: 'thing',
          name: 'n1',
          // as mentioned above there was no awsregion field on the insert event
        },
      },
    ]);

    const collected = await fromDynamodb(events).toArray();

    expect(collected.length).toBe(1);
    expect(collected[0]).toEqual({
      record: {
        eventID: '0',
        eventName: 'INSERT',
        eventSource: 'aws:dynamodb',
        awsRegion: 'us-west-2',
        dynamodb: {
          ApproximateCreationDateTime: 1572832690,
          Keys: { pk: { S: '1' }, sk: { S: 'thing' } },
          NewImage: { pk: { S: '1' }, sk: { S: 'thing' }, discriminator: { S: 'thing' }, name: { S: 'n1' } },
          OldImage: undefined,
          SequenceNumber: '0',
          StreamViewType: 'NEW_AND_OLD_IMAGES',
        },
      },
      event: {
        id: '0',
        type: 'thing-created',
        partitionKey: '1',
        timestamp: 1572832690000,
        tags: { region: 'us-west-2' },
        raw: {
          new: { pk: '1', sk: 'thing', discriminator: 'thing', name: 'n1' },
          old: undefined,
        },
      },
    });
  });

  it('should prefer image timestamp if present', async () => {
    const events = toDynamodbRecords([
      {
        timestamp: 1572832690,
        keys: { pk: '1', sk: 'thing' },
        newImage: {
          pk: '1',
          sk: 'thing',
          discriminator: 'thing',
          name: 'n1',
          timestamp: 1572832690001,
          // insert in the current region will not have the awsregion field
        },
      },
      // dynamodb stream emits an extra update event as it adorns the 'aws:rep' global table metadata
      // so this extra event should be skipped
      {
        timestamp: 1572832690,
        keys: { pk: '1', sk: 'thing' },
        newImage: { pk: '1', sk: 'thing', discriminator: 'thing', name: 'n1', awsregion: 'us-west-2' },
        oldImage: { pk: '1', sk: 'thing', discriminator: 'thing', name: 'n1' },
      },
    ]);

    const collected = await fromDynamodb(events).toArray();

    expect(collected.length).toBe(1);
    expect(collected[0]).toEqual({
      record: {
        eventID: '0',
        eventName: 'INSERT',
        eventSource: 'aws:dynamodb',
        awsRegion: 'us-west-2',
        dynamodb: {
          ApproximateCreationDateTime: 1572832690,
          Keys: { pk: { S: '1' }, sk: { S: 'thing' } },
          NewImage: {
            pk: { S: '1' },
            sk: { S: 'thing' },
            discriminator: { S: 'thing' },
            name: { S: 'n1' },
            timestamp: { N: '1572832690001' },
          },
          OldImage: undefined,
          SequenceNumber: '0',
          StreamViewType: 'NEW_AND_OLD_IMAGES',
        },
      },
      event: {
        id: '0',
        type: 'thing-created',
        partitionKey: '1',
        timestamp: 1572832690001,
        tags: { region: 'us-west-2' },
        raw: {
          new: { pk: '1', sk: 'thing', discriminator: 'thing', name: 'n1', timestamp: 1572832690001 },
          old: undefined,
        },
      },
    });
  });

  it('should prefer approximate timestamp if flag set', async () => {
    const events = toDynamodbRecords([
      {
        timestamp: 1572832690,
        keys: { pk: '1', sk: 'thing' },
        newImage: {
          pk: '1',
          sk: 'thing',
          discriminator: 'thing',
          name: 'n1',
          timestamp: 1572832690001,
          // insert in the current region will not have the awsregion field
        },
      },
      // dynamodb stream emits an extra update event as it adorns the 'aws:rep' global table metadata
      // so this extra event should be skipped
      {
        timestamp: 1572832690,
        keys: { pk: '1', sk: 'thing' },
        newImage: { pk: '1', sk: 'thing', discriminator: 'thing', name: 'n1', awsregion: 'us-west-2' },
        oldImage: { pk: '1', sk: 'thing', discriminator: 'thing', name: 'n1' },
      },
    ]);

    const collected = await fromDynamodb(events, { preferApproximateTimestamp: true }).toArray();

    expect(collected.length).toBe(1);
    expect(collected[0]).toEqual({
      record: {
        eventID: '0',
        eventName: 'INSERT',
        eventSource: 'aws:dynamodb',
        awsRegion: 'us-west-2',
        dynamodb: {
          ApproximateCreationDateTime: 1572832690,
          Keys: { pk: { S: '1' }, sk: { S: 'thing' } },
          NewImage: {
            pk: { S: '1' },
            sk: { S: 'thing' },
            discriminator: { S: 'thing' },
            name: { S: 'n1' },
            timestamp: { N: '1572832690001' },
          },
          OldImage: undefined,
          SequenceNumber: '0',
          StreamViewType: 'NEW_AND_OLD_IMAGES',
        },
      },
      event: {
        id: '0',
        type: 'thing-created',
        partitionKey: '1',
        timestamp: 1572832690000,
        tags: { region: 'us-west-2' },
        raw: {
          new: { pk: '1', sk: 'thing', discriminator: 'thing', name: 'n1', timestamp: 1572832690001 },
          old: undefined,
        },
      },
    });
  });

  it('should parse MODIFY record', async () => {
    const events = toDynamodbRecords([
      {
        timestamp: 1572832690,
        keys: { pk: '1', sk: 'thing' },
        newImage: {
          pk: '1',
          sk: 'thing',
          discriminator: 'thing',
          name: 'n1',
          // the current region
          awsregion: 'us-west-2',
        },
        oldImage: {
          pk: '1',
          sk: 'thing',
          discriminator: 'thing',
          name: 'N1',
          // previously updated in another region
          awsregion: 'us-east-1',
        },
      },
      // replicated records emit events as well
      // this replica event should be skipped
      {
        timestamp: 1572832990,
        keys: { pk: '1', sk: 'thing' },
        newImage: {
          pk: '1',
          sk: 'thing',
          discriminator: 'thing',
          name: 'n1',
          // not the current region
          awsregion: 'us-east-1',
        },
        oldImage: {
          pk: '1',
          sk: 'thing',
          discriminator: 'thing',
          name: 'N1',
          // previously updated in current region
          awsregion: 'us-west-2',
        },
      },
    ]);

    const collected = await fromDynamodb(events).toArray();

    expect(collected.length).toBe(1);
    expect(collected[0]).toEqual({
      record: {
        eventID: '0',
        eventName: 'MODIFY',
        eventSource: 'aws:dynamodb',
        awsRegion: 'us-west-2',
        dynamodb: {
          ApproximateCreationDateTime: 1572832690,
          Keys: { pk: { S: '1' }, sk: { S: 'thing' } },
          NewImage: {
            pk: { S: '1' },
            sk: { S: 'thing' },
            discriminator: { S: 'thing' },
            name: { S: 'n1' },
            awsregion: { S: 'us-west-2' },
          },
          OldImage: {
            pk: { S: '1' },
            sk: { S: 'thing' },
            discriminator: { S: 'thing' },
            name: { S: 'N1' },
            awsregion: { S: 'us-east-1' },
          },
          SequenceNumber: '0',
          StreamViewType: 'NEW_AND_OLD_IMAGES',
        },
      },
      event: {
        id: '0',
        type: 'thing-updated',
        partitionKey: '1',
        timestamp: 1572832690000,
        tags: { region: 'us-west-2' },
        raw: {
          new: { pk: '1', sk: 'thing', discriminator: 'thing', name: 'n1', awsregion: 'us-west-2' },
          old: { pk: '1', sk: 'thing', discriminator: 'thing', name: 'N1', awsregion: 'us-east-1' },
        },
      },
    });
  });

  it('should parse REMOVE record with no discriminator field', async () => {
    const events = toDynamodbRecords([
      {
        timestamp: 1572832690,
        keys: { pk: '1', sk: 'thing' },
        oldImage: {
          pk: '1',
          sk: 'thing',
          name: 'N1',
          // deleted in current region
          awsregion: 'us-west-2',
        },
      },
      // replicated records emit events as well
      // this replica event should be skipped
      {
        timestamp: 1572832990,
        keys: { pk: '1', sk: 'thing' },
        oldImage: {
          pk: '1',
          sk: 'thing',
          discriminator: 'thing',
          name: 'N1',
          // deleted in another region
          awsregion: 'us-east-1',
        },
      },
    ]);

    const collected = await fromDynamodb(events).toArray();

    expect(collected.length).toBe(1);
    expect(collected[0]).toEqual({
      record: {
        eventID: '0',
        eventName: 'REMOVE',
        eventSource: 'aws:dynamodb',
        awsRegion: 'us-west-2',
        dynamodb: {
          ApproximateCreationDateTime: 1572832690,
          Keys: { pk: { S: '1' }, sk: { S: 'thing' } },
          NewImage: undefined,
          OldImage: {
            pk: { S: '1' },
            sk: { S: 'thing' },
            name: { S: 'N1' },
            awsregion: { S: 'us-west-2' },
          },
          SequenceNumber: '0',
          StreamViewType: 'NEW_AND_OLD_IMAGES',
        },
      },
      event: {
        id: '0',
        type: 'thing-deleted',
        partitionKey: '1',
        timestamp: 1572832690000,
        tags: { region: 'us-west-2' },
        raw: {
          new: undefined,
          old: { pk: '1', sk: 'thing', name: 'N1', awsregion: 'us-west-2' },
        },
      },
    });
  });

  it('should parse soft delete record', async () => {
    const events = toDynamodbRecords([
      {
        timestamp: 1572832690,
        keys: { pk: '1', sk: 'thing' },
        newImage: {
          pk: '1',
          sk: 'thing',
          discriminator: 'thing',
          name: 'n1',
          // the soft delete info
          deleted: true,
          ttl: ttl(1572832690000, 2),
        },
        oldImage: { pk: '1', sk: 'thing', discriminator: 'thing', name: 'N1' },
      },
    ]);

    const collected = await fromDynamodb(events).toArray();

    expect(collected.length).toBe(1);
    expect(collected[0]).toEqual({
      record: {
        eventID: '0',
        eventName: 'MODIFY',
        eventSource: 'aws:dynamodb',
        awsRegion: 'us-west-2',
        dynamodb: {
          ApproximateCreationDateTime: 1572832690,
          Keys: { pk: { S: '1' }, sk: { S: 'thing' } },
          NewImage: {
            pk: { S: '1' },
            sk: { S: 'thing' },
            discriminator: { S: 'thing' },
            name: { S: 'n1' },
            deleted: { BOOL: true },
            ttl: { N: '1573005490' },
          },
          OldImage: { pk: { S: '1' }, sk: { S: 'thing' }, discriminator: { S: 'thing' }, name: { S: 'N1' } },
          SequenceNumber: '0',
          StreamViewType: 'NEW_AND_OLD_IMAGES',
        },
      },
      event: {
        id: '0',
        type: 'thing-deleted',
        partitionKey: '1',
        timestamp: 1572832690000,
        tags: { region: 'us-west-2' },
        raw: {
          new: { pk: '1', sk: 'thing', discriminator: 'thing', name: 'n1', deleted: true, ttl: 1573005490 },
          old: { pk: '1', sk: 'thing', discriminator: 'thing', name: 'N1' },
        },
      },
    });
  });

  it('should parse soft undelete record', async () => {
    const events = toDynamodbRecords([
      {
        timestamp: 1572832690,
        keys: { pk: '1', sk: 'thing' },
        newImage: {
          pk: '1',
          sk: 'thing',
          discriminator: 'thing',
          name: 'n1',
          // clear the soft delete info
          deleted: null,
          ttl: null,
        },
        oldImage: { pk: '1', sk: 'thing', discriminator: 'thing', name: 'N1', deleted: true, ttl: 1573005490 },
      },
    ]);

    const collected = await fromDynamodb(events).toArray();

    expect(collected.length).toBe(1);
    expect(collected[0]).toEqual({
      record: {
        eventID: '0',
        eventName: 'MODIFY',
        eventSource: 'aws:dynamodb',
        awsRegion: 'us-west-2',
        dynamodb: {
          ApproximateCreationDateTime: 1572832690,
          Keys: { pk: { S: '1' }, sk: { S: 'thing' } },
          NewImage: {
            pk: { S: '1' },
            sk: { S: 'thing' },
            discriminator: { S: 'thing' },
            name: { S: 'n1' },
            deleted: { NULL: true },
            ttl: { NULL: true },
          },
          OldImage: {
            pk: { S: '1' },
            sk: { S: 'thing' },
            discriminator: { S: 'thing' },
            name: { S: 'N1' },
            deleted: { BOOL: true },
            ttl: { N: '1573005490' },
          },
          SequenceNumber: '0',
          StreamViewType: 'NEW_AND_OLD_IMAGES',
        },
      },
      event: {
        id: '0',
        type: 'thing-undeleted',
        partitionKey: '1',
        timestamp: 1572832690000,
        tags: { region: 'us-west-2' },
        raw: {
          new: { pk: '1', sk: 'thing', discriminator: 'thing', name: 'n1', deleted: null, ttl: null },
          old: { pk: '1', sk: 'thing', discriminator: 'thing', name: 'N1', deleted: true, ttl: 1573005490 },
        },
      },
    });
  });

  it('should parse REMOVE record for expired soft delete', async () => {
    // by default we will assume it is ok, even beneficial,
    // to publish an additional deleted event after the ttl expiration
    // otherwise just filter them in your pipeline
    const events = toDynamodbRecords([
      {
        timestamp: 1573005490,
        keys: { pk: '1', sk: 'thing' },
        oldImage: {
          pk: '1',
          sk: 'thing',
          name: 'N1',
          // the soft delete info
          deleted: true,
          ttl: 1573005490,
        },
      },
    ]);

    const collected = await fromDynamodb(events).toArray();

    expect(collected.length).toBe(1);
    expect(collected[0]).toEqual({
      record: {
        eventID: '0',
        eventName: 'REMOVE',
        eventSource: 'aws:dynamodb',
        awsRegion: 'us-west-2',
        dynamodb: {
          ApproximateCreationDateTime: 1573005490,
          Keys: { pk: { S: '1' }, sk: { S: 'thing' } },
          NewImage: undefined,
          OldImage: {
            pk: { S: '1' },
            sk: { S: 'thing' },
            name: { S: 'N1' },
            deleted: { BOOL: true },
            ttl: { N: '1573005490' },
          },
          SequenceNumber: '0',
          StreamViewType: 'NEW_AND_OLD_IMAGES',
        },
      },
      event: {
        id: '0',
        type: 'thing-deleted',
        partitionKey: '1',
        timestamp: 1573005490000,
        tags: { region: 'us-west-2' },
        raw: {
          new: undefined,
          old: { pk: '1', sk: 'thing', name: 'N1', deleted: true, ttl: 1573005490 },
        },
      },
    });
  });

  it('should ignore expired ttl', async () => {
    const events = toDynamodbRecords([
      {
        timestamp: 1573005490,
        keys: { pk: '1', sk: 'thing' },
        oldImage: { pk: '1', sk: 'thing', name: 'N1', ttl: 1573005490, timestamp: 1573005490000 },
        ttlDelete: true,
      },
      {
        timestamp: 1573005490,
        keys: { pk: '1', sk: 'thing' },
        oldImage: { pk: '1', sk: 'thing', name: 'N1', ttl: 1573015491, timestamp: 1573005490000 },
      },
    ]);

    const collected = await fromDynamodb(events, { ignoreTtlExpiredEvents: true }).toArray();

    expect(collected.length).toBe(1);
  });

  it('should ignore replicated ttl', async () => {
    const events = toDynamodbRecords([
      {
        timestamp: 1573005491,
        keys: { pk: '1', sk: 'thing' },
        oldImage: { pk: '1', sk: 'thing', name: 'N1', ttl: 1573005490, timestamp: 1573005490000 },
      },
      {
        timestamp: 1573005490,
        keys: { pk: '1', sk: 'thing' },
        oldImage: {
          pk: '1',
          sk: 'thing',
          name: 'N1',
          ttl: 1573015490, // expired, has no identity attributes to indicate ttl delete
          timestamp: 1573005490000,
        },
      },
    ]);

    const collected = await fromDynamodb(events, { ignoreTtlExpiredEvents: true }).toArray();

    expect(collected.length).toBe(1);
  });

  it('should passes through record with no ttl if ignore ttl events is true', async () => {
    const events = toDynamodbRecords([
      {
        timestamp: 1573005491,
        keys: { pk: '1', sk: 'thing' },
        oldImage: { pk: '1', sk: 'thing', name: 'N1', timestamp: 1573005490000 },
      },
      {
        timestamp: 1573005490,
        keys: { pk: '1', sk: 'thing' },
        oldImage: { pk: '1', sk: 'thing', name: 'N1', timestamp: 1573005490000 },
      },
    ]);

    const collected = await fromDynamodb(events, { ignoreTtlExpiredEvents: true }).toArray();

    expect(collected.length).toBe(2);
  });

  it('should keep replica records if ignoreReplicas is false', async () => {
    const events = toDynamodbRecords([
      {
        timestamp: 1572832690,
        keys: { pk: '1', sk: 'thing' },
        newImage: {
          pk: '1',
          sk: 'thing',
          discriminator: 'thing',
          name: 'n1',
          // the current region
          awsregion: 'us-west-2',
        },
        oldImage: {
          pk: '1',
          sk: 'thing',
          discriminator: 'thing',
          name: 'N1',
          // previously updated in another region
          awsregion: 'us-east-1',
        },
      },
      // replicated records emit events as well
      // this replica event should be skipped
      {
        timestamp: 1572832990,
        keys: { pk: '1', sk: 'thing' },
        newImage: {
          pk: '1',
          sk: 'thing',
          discriminator: 'thing',
          name: 'n1',
          // not the current region
          awsregion: 'us-east-1',
        },
        oldImage: {
          pk: '1',
          sk: 'thing',
          discriminator: 'thing',
          name: 'N1',
          // previously updated in current region
          awsregion: 'us-west-2',
        },
      },
    ]);

    const collected = await fromDynamodb(events, { ignoreReplicas: false }).toArray();

    expect(collected.length).toBe(2);
    expect(collected[0]).toEqual({
      record: {
        eventID: '0',
        eventName: 'MODIFY',
        eventSource: 'aws:dynamodb',
        awsRegion: 'us-west-2',
        dynamodb: {
          ApproximateCreationDateTime: 1572832690,
          Keys: { pk: { S: '1' }, sk: { S: 'thing' } },
          NewImage: {
            pk: { S: '1' },
            sk: { S: 'thing' },
            discriminator: { S: 'thing' },
            name: { S: 'n1' },
            awsregion: { S: 'us-west-2' },
          },
          OldImage: {
            pk: { S: '1' },
            sk: { S: 'thing' },
            discriminator: { S: 'thing' },
            name: { S: 'N1' },
            awsregion: { S: 'us-east-1' },
          },
          SequenceNumber: '0',
          StreamViewType: 'NEW_AND_OLD_IMAGES',
        },
      },
      event: {
        id: '0',
        type: 'thing-updated',
        partitionKey: '1',
        timestamp: 1572832690000,
        tags: { region: 'us-west-2' },
        raw: {
          new: { pk: '1', sk: 'thing', discriminator: 'thing', name: 'n1', awsregion: 'us-west-2' },
          old: { pk: '1', sk: 'thing', discriminator: 'thing', name: 'N1', awsregion: 'us-east-1' },
        },
      },
    });

    expect(collected[1]).toEqual({
      record: {
        eventID: '1',
        eventName: 'MODIFY',
        eventSource: 'aws:dynamodb',
        awsRegion: 'us-east-1',
        dynamodb: {
          ApproximateCreationDateTime: 1572832990,
          Keys: { pk: { S: '1' }, sk: { S: 'thing' } },
          NewImage: {
            pk: { S: '1' },
            sk: { S: 'thing' },
            discriminator: { S: 'thing' },
            name: { S: 'n1' },
            awsregion: { S: 'us-east-1' },
          },
          OldImage: {
            pk: { S: '1' },
            sk: { S: 'thing' },
            discriminator: { S: 'thing' },
            name: { S: 'N1' },
            awsregion: { S: 'us-west-2' },
          },
          SequenceNumber: '1',
          StreamViewType: 'NEW_AND_OLD_IMAGES',
        },
      },
      event: {
        id: '1',
        type: 'thing-updated',
        partitionKey: '1',
        timestamp: 1572832990000,
        tags: { region: 'us-east-1' },
        raw: {
          new: { pk: '1', sk: 'thing', discriminator: 'thing', name: 'n1', awsregion: 'us-east-1' },
          old: { pk: '1', sk: 'thing', discriminator: 'thing', name: 'N1', awsregion: 'us-west-2' },
        },
      },
    });
  });
});

describe('fromDynamodb: item schemas', () => {
  const ThingItem = z.object({ pk: z.string(), sk: z.string(), discriminator: z.literal('thing'), name: z.string().trim() });
  const change = (newImage?: object, oldImage?: object, discriminator = 'thing') =>
    toDynamodbRecords([
      {
        timestamp: 1,
        keys: { pk: '1', sk: discriminator },
        ...(newImage ? { newImage: { pk: '1', sk: discriminator, discriminator, ...newImage } } : {}),
        ...(oldImage ? { oldImage: { pk: '1', sk: discriminator, discriminator, ...oldImage } } : {}),
      },
    ]);

  it("validates every change to an entity against the entity's schema", async () => {
    const schemas = { thing: ThingItem };
    const [created] = await fromDynamodb(change({ name: ' One ' }), { schemas }).toArray();
    expect(created?.event.type).toBe('thing-created');
    expect(created?.event.raw.new).toEqual({ pk: '1', sk: 'thing', discriminator: 'thing', name: 'One' });
    const [updated] = await fromDynamodb(change({ name: 'Two' }, { name: 'One' }), { schemas }).toArray();
    expect(updated?.event.raw).toMatchObject({ new: { name: 'Two' }, old: { name: 'One' } });
    const [deleted] = await fromDynamodb(change(undefined, { name: 'One' }), { schemas }).toArray();
    expect(deleted?.event.raw).toEqual({ old: { pk: '1', sk: 'thing', discriminator: 'thing', name: 'One' } });
  });

  it("faults a change whose image doesn't match, and leaves entities without a schema alone", async () => {
    const errors: Error[] = [];
    const out = await fromDynamodb(change({ name: 'Two' }, { name: 42 }), { schemas: { thing: ThingItem } })
      .errors((e) => void errors.push(e))
      .toArray();
    expect(out).toEqual([]);
    expect(errors[0]).toBeInstanceOf(Fault);
    expect(errors[0]?.message).toMatch(/^The old image of .* \(thing-updated\) doesn't match its schema: name:/);
    const [element] = await fromDynamodb(change({ size: 'any' }, undefined, 'element'), { schemas: { thing: ThingItem } }).toArray();
    expect(element?.event.raw.new).toMatchObject({ size: 'any' });
  });
});
