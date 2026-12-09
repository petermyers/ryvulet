import { strop } from 'strop';
import { GetObjectCommand, HeadObjectCommand, ListObjectsV2Command, PutObjectCommand, DeleteObjectCommand, CopyObjectCommand, S3Client } from '@aws-sdk/client-s3';
import { mockClient } from 'aws-sdk-client-mock';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { Fault, assemble, clearClients, compress, type EventEnvelope } from '@ryvulet/core';
import {
  S3Connector,
  claimCheckKey,
  copyS3Object,
  deleteObjectFromS3,
  fromS3,
  fromS3Event,
  fromSqsSnsS3,
  getObjectFromS3,
  getObjectFromS3AsByteArray,
  getObjectFromS3AsStream,
  headS3Object,
  listObjectsFromS3,
  pageObjectsFromS3,
  putObjectToS3,
  s3,
  s3ClaimCheck,
  splitS3Object,
  toS3Records,
  toSqsSnsS3Records,
} from '../src/index.ts';

/** A GetObject body: the three ways the connector reads one. */
export function body(text: string): never {
  const bytes = new TextEncoder().encode(text);
  return {
    transformToString: async () => text,
    transformToByteArray: async () => bytes,
    transformToWebStream: () =>
      new ReadableStream<Uint8Array>({
        start(controller) {
          // in two chunks, split mid-line
          controller.enqueue(bytes.slice(0, 5));
          controller.enqueue(bytes.slice(5));
          controller.close();
        },
      }),
  } as never;
}

const s3mock = mockClient(S3Client);
beforeEach(() => {
  s3mock.reset();
  clearClients();
  vi.stubEnv('AWS_REGION', 'us-west-2');
});
afterEach(() => vi.unstubAllEnvs());

describe('S3Connector', () => {
  it('defaults the bucket from the env at each request, and needs one', async () => {
    s3mock.on(PutObjectCommand).resolves({});
    const connector = new S3Connector();
    await expect(connector.putObject({ Key: 'k', Body: 'b' })).rejects.toThrow('No bucket');
    vi.stubEnv('BUCKET_NAME', 'b1');
    await connector.putObject({ Key: 'k', Body: 'b' });
    expect(s3mock.commandCalls(PutObjectCommand)[0]?.args[0].input.Bucket).toBe('b1');
  });

  it('reads bodies as text, bytes or a stream', async () => {
    s3mock.on(GetObjectCommand).resolves({ Body: body('hello') });
    const connector = new S3Connector({ bucketName: 'b' });
    expect((await connector.getObject({ Key: 'k' })).Body).toBe('hello');
    expect(new TextDecoder().decode((await connector.getObjectAsByteArray({ Key: 'k' })).Body)).toBe('hello');
    s3mock.on(GetObjectCommand).resolves({});
    expect((await connector.getObject({ Key: 'k' })).Body).toBe('');
    await expect(connector.getObjectStream({ Key: 'k' })).rejects.toThrow('No body for s3://b/k');
  });
});

describe('sinks and queries', () => {
  it('put, delete, copy and head pass uows without a request through', async () => {
    s3mock.on(PutObjectCommand).resolves({ ETag: 'p' });
    s3mock.on(DeleteObjectCommand).resolves({ DeleteMarker: true });
    s3mock.on(CopyObjectCommand).resolves({});
    s3mock.on(HeadObjectCommand).resolves({ ContentLength: 3 });
    const opts = { bucketName: 'b' };
    const out = await strop([
      { putRequest: { Key: 'a', Body: 'x' }, deleteRequest: { Key: 'a' }, copyRequest: { Key: 'c', CopySource: 'b/a' }, headRequest: { Key: 'a' } },
      {},
    ])
      .through(putObjectToS3(opts))
      .through(deleteObjectFromS3(opts))
      .through(copyS3Object({ ...opts, rate: { num: 10, ms: 10 } }))
      .through(headS3Object(opts))
      .toArray();
    expect(out[0]).toMatchObject({ putResponse: { ETag: 'p' }, deleteResponse: { DeleteMarker: true }, headResponse: { ContentLength: 3 } });
    expect(out[1]).toEqual({});
  });

  it('gets objects, and splits them into lines', async () => {
    s3mock.on(GetObjectCommand).resolves({ Body: body('one\ntwo\n\nthree\n') });
    const got = await strop([{ getRequest: { Key: 'k' } }]).through(getObjectFromS3({ bucketName: 'b' })).toArray();
    await expect(splitS3Object(strop(got)).toArray()).resolves.toMatchObject([{ split: 'one' }, { split: 'two' }, { split: 'three' }]);
    const bytes = await strop([{ getRequest: { Key: 'k' } }]).through(getObjectFromS3AsByteArray({ bucketName: 'b' })).toArray();
    expect(bytes[0]?.getResponse?.Body).toBeInstanceOf(Uint8Array);
  });

  it('streams an object as a uow per line, faulting a failed get', async () => {
    s3mock.on(GetObjectCommand).resolves({ Body: body('one\ntwo\nthree') });
    const lines = await strop([{ id: 1, getRequest: { Key: 'k' } }, { id: 2 }])
      .through(getObjectFromS3AsStream({ bucketName: 'b', splitFilter: (l) => l !== 'two' }))
      .toArray();
    expect(lines.map((u) => [u.id, u.getResponse?.line])).toEqual([
      [1, 'one'],
      [1, 'three'],
      [2, undefined],
    ]);

    s3mock.on(GetObjectCommand).rejects(new Error('denied'));
    const errors: unknown[] = [];
    await strop([{ getRequest: { Key: 'k' } }])
      .through(getObjectFromS3AsStream({ bucketName: 'b' }))
      .errors((e) => void errors.push(e))
      .toArray();
    expect(errors[0]).toBeInstanceOf(Fault);
  });

  it('lists one page, or every page as a uow per object', async () => {
    s3mock
      .on(ListObjectsV2Command)
      .resolvesOnce({ Contents: [{ Key: 'a' }, { Key: 'b' }], IsTruncated: true, NextContinuationToken: 't' })
      .resolvesOnce({ Contents: [{ Key: 'c' }] });
    const paged = await strop([{ listRequest: { Prefix: 'p/' } }, {}]).through(pageObjectsFromS3({ bucketName: 'b' })).toArray();
    expect(paged.map((u) => u.listResponse?.Content.Key)).toEqual(['a', 'b', 'c', undefined]);
    expect(s3mock.commandCalls(ListObjectsV2Command)[1]?.args[0].input.ContinuationToken).toBe('t');

    s3mock.reset();
    s3mock.on(ListObjectsV2Command).resolves({ KeyCount: 0 });
    const listed = await strop([{ listRequest: {} }]).through(listObjectsFromS3({ bucketName: 'b' })).toArray();
    expect(listed[0]?.listResponse?.KeyCount).toBe(0);

    s3mock.on(ListObjectsV2Command).rejects(new Error('denied'));
    const errors: unknown[] = [];
    await strop([{ listRequest: {} }]).through(pageObjectsFromS3({ bucketName: 'b' })).errors((e) => void errors.push(e)).toArray();
    expect(errors[0]).toBeInstanceOf(Fault);
  });
});

describe('fromS3Event', () => {
  const stored = { id: 'e1', type: 'thing-submitted', timestamp: 1, big: 'x'.repeat(100) };

  it('fetches and parses the event in each object notified', async () => {
    s3mock.on(GetObjectCommand).resolves({ Body: body(JSON.stringify(stored, compress({ compressionThreshold: 10 }))) });
    const out = await fromS3Event(toSqsSnsS3Records([{ bucket: 'lake', key: 'us-west-2/a+b%3A1' }])).toArray();
    expect(out.map((u) => u.event)).toEqual([stored]);
    expect(s3mock.commandCalls(GetObjectCommand)[0]?.args[0].input).toEqual({ Bucket: 'lake', Key: 'us-west-2/a b:1' });
    expect(out[0]?.record.s3.s3.bucket.name).toBe('lake');
  });

  it('defaults the id to the key, and faults bad notifications and objects', async () => {
    s3mock.on(GetObjectCommand).resolvesOnce({ Body: body('{"type":"t","timestamp":1}') }).resolves({ Body: body('not json') });
    const errors: Fault[] = [];
    const out = await fromS3Event({
      Records: [...toSqsSnsS3Records([{ bucket: 'b', key: 'k1' }, { bucket: 'b', key: 'k2' }]).Records, { body: 'garbage' }],
    })
      .errors((e) => void errors.push(e as Fault))
      .toArray();
    expect(out.map((u) => u.event.id)).toEqual(['k1']);
    expect(errors.map((e) => e.uow)).toEqual([expect.objectContaining({ record: expect.objectContaining({ s3: expect.anything() }) }), { record: { body: 'garbage' } }]);
  });
});

describe('s3ClaimCheck', () => {
  const event: EventEnvelope = { id: 'e1', type: 't', partitionKey: 'p', timestamp: 1, tags: { a: 'b' } };

  it('stores the event and returns a pointer, and redeems it', async () => {
    vi.stubEnv('CLAIMCHECK_BUCKET_NAME', 'lake');
    s3mock.on(PutObjectCommand).resolves({});
    const claimCheck = s3ClaimCheck();
    const pointer = await claimCheck.store({ ...event, data: 'big' } as EventEnvelope);
    const key = s3mock.commandCalls(PutObjectCommand)[0]?.args[0].input.Key ?? '';
    expect(key).toMatch(/^us-west-2\/claimchecks\/\d{4}\/\d{2}\/\d{2}\/\d{2}\/e1$/);
    expect(pointer).toEqual({ ...event, s3: { bucket: 'lake', key } });

    s3mock.on(GetObjectCommand).resolves({ Body: body(JSON.stringify({ ...event, data: 'big' })) });
    expect(await claimCheck.redeem(pointer)).toEqual({ ...event, data: 'big' });
    expect(claimCheckKey(event, new Date(Date.UTC(2026, 0, 2, 3)))).toBe('us-west-2/claimchecks/2026/01/02/03/e1');
  });

  it('needs a bucket', async () => {
    await expect(s3ClaimCheck().store(event)).rejects.toThrow('No claim-check bucket');
  });
});

describe('materializeS3', () => {
  type Events = { 'thing-submitted': { thing: { id: string } } };
  const { materializeS3 } = s3<Events>();

  it('gets, puts and deletes objects for matching events', async () => {
    s3mock.on(GetObjectCommand).resolves({ Body: body('old') });
    s3mock.on(PutObjectCommand).resolves({});
    s3mock.on(DeleteObjectCommand).resolves({});
    const rule = materializeS3({
      id: 's3m',
      eventType: 'thing-submitted',
      bucketName: 'site',
      toGetRequest: (uow) => ({ Key: `things/${uow.event.thing.id}` }),
      toPutRequest: (uow) => ({ Key: `things/${uow.event.thing.id}`, Body: `${uow.getResponse?.Body}+new` }),
      toDeleteRequest: () => ({ Key: 'stale' }),
    });
    const source = strop([{ record: {}, event: { id: '1', type: 'thing-submitted', timestamp: 1, thing: { id: 't1' } } }]);
    await assemble(source, [rule]).done();
    expect(s3mock.commandCalls(PutObjectCommand)[0]?.args[0].input).toEqual({ Bucket: 'site', Key: 'things/t1', Body: 'old+new' });
    expect(s3mock.commandCalls(DeleteObjectCommand)[0]?.args[0].input.Key).toBe('stale');
  });
});

describe('edge cases', () => {
  it('getObjectAsByteArray: an object without a body is empty', async () => {
    s3mock.on(GetObjectCommand).resolves({});
    expect((await new S3Connector({ bucketName: 'b' }).getObjectAsByteArray({ Key: 'k' })).Body).toEqual(new Uint8Array());
  });

  it('getObjectFromS3AsStream: defaults (bucket from the env, every non-empty line)', async () => {
    vi.stubEnv('BUCKET_NAME', 'b');
    s3mock.on(GetObjectCommand).resolves({ Body: body('one\ntwo') });
    const lines = await strop([{ getRequest: { Key: 'k' } }]).through(getObjectFromS3AsStream()).toArray();
    expect(lines.map((u) => u.getResponse?.line)).toEqual(['one', 'two']);
  });

  it('splitS3Object passes uows without a response through', async () => {
    await expect(splitS3Object(strop([{ record: 1 }])).toArray()).resolves.toEqual([{ record: 1 }]);
  });

  it('fromS3Event: a notification without Records has no events', async () => {
    const out = await fromS3Event({ Records: [{ body: JSON.stringify({ Message: '{}' }) }] }).toArray();
    expect(out).toEqual([]);
  });

  it('toS3Records defaults the region to us-west-2', () => {
    vi.stubEnv('AWS_REGION', undefined);
    expect(toS3Records([{ bucket: 'b', key: 'k' }]).Records[0]?.awsRegion).toBe('us-west-2');
  });

  it('s3ClaimCheck: a pointer for an event without partitionKey or tags', async () => {
    s3mock.on(PutObjectCommand).resolves({});
    const pointer = await s3ClaimCheck({ bucketName: 'lake' }).store({ id: 'e1', type: 't', timestamp: 1 });
    expect(pointer).toEqual({ id: 'e1', type: 't', timestamp: 1, s3: { bucket: 'lake', key: expect.any(String) } });
  });
});

describe('record-only S3 sources', () => {
  it('fromS3: a uow per notification record', async () => {
    const out = await fromS3(toS3Records([{ bucket: 'b', key: 'k1' }, { bucket: 'b', key: 'k2' }])).toArray();
    expect(out.map((u) => u.record.s3.object.key)).toEqual(['k1', 'k2']);
  });

  it('fromSqsSnsS3: a uow per object, with each layer, faulting unparseable messages', async () => {
    const errors: Fault[] = [];
    const out = await fromSqsSnsS3({
      Records: [...toSqsSnsS3Records([{ bucket: 'b', key: 'k1' }]).Records, { body: JSON.stringify({ Message: '{}' }) }, { body: '{' }],
    })
      .errors((e) => void errors.push(e as Fault))
      .toArray();
    expect(out.map((u) => [u.record.s3.s3.object.key, typeof u.record.sns.Message, typeof u.record.sqs.body])).toEqual([['k1', 'string', 'string']]);
    expect(errors.map((e) => e.uow)).toEqual([{ record: { body: '{' } }]);
  });
});
