import { strop } from 'strop';
import { FirehoseClient, PutRecordBatchCommand } from '@aws-sdk/client-firehose';
import { mockClient } from 'aws-sdk-client-mock';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { Fault, clearClients, type EventEnvelope } from '@ryvulet/core';
import { FirehoseConnector, sendToFirehose } from '../src/index.ts';
import { memoryClaimCheck } from '../../core/test/helpers.ts';

const event = (id: string, extra: object = {}): EventEnvelope => ({ id, type: 'p1', timestamp: 1, ...extra });
const lines = (firehose: ReturnType<typeof mockClient>) =>
  firehose
    .commandCalls(PutRecordBatchCommand)
    .flatMap((c) => (c.args[0].input as { Records: { Data: Uint8Array }[] }).Records)
    .map((r) => Buffer.from(r.Data).toString());

describe('sendToFirehose', () => {
  const firehose = mockClient(FirehoseClient);
  beforeEach(() => {
    firehose.reset();
    clearClients();
  });
  afterEach(() => vi.unstubAllEnvs());

  it('sends each emit as a line of JSON, in batches, passing uows with nothing to emit', async () => {
    vi.stubEnv('DELIVERY_STREAM_NAME', 'ds1');
    firehose.on(PutRecordBatchCommand).resolves({ FailedPutCount: 0, RequestResponses: [{ RecordId: 'r' }] });
    const out = await strop([{ emit: event('1') }, { emit: event('2') }, {}, { emit: {} as EventEnvelope }, { emit: event('3') }])
      .through(sendToFirehose({ batchSize: 2 }))
      .toArray();
    expect(out).toHaveLength(5);
    const calls = firehose.commandCalls(PutRecordBatchCommand);
    expect(calls[0]?.args[0].input.DeliveryStreamName).toBe('ds1');
    expect(lines(firehose).map((l) => l.endsWith('\n') && JSON.parse(l).id)).toEqual(['1', '2', '3']);
    expect(JSON.parse(lines(firehose)[0]!)).toMatchObject({ tags: { pipeline: 'undefined' } });
    expect(out.find((u) => 'emit' in u && u.emit?.id === '1')).toMatchObject({ putRecordBatchResponse: { RequestResponses: [{ RecordId: 'r' }], attempts: 1 } });
  });

  it('skips the request for a batch with nothing to send', async () => {
    const out = await strop([{}, {}]).through(sendToFirehose({ deliveryStreamName: 'd' })).toArray();
    expect(out).toEqual([{}, {}]);
    expect(firehose.commandCalls(PutRecordBatchCommand)).toHaveLength(0);
  });

  it('caps the batch size at 500, and reads it and parallel from env', async () => {
    vi.stubEnv('FIREHOSE_BATCH_SIZE', '1000');
    vi.stubEnv('FIREHOSE_PARALLEL', '2');
    firehose.on(PutRecordBatchCommand).resolves({ FailedPutCount: 0 });
    const uows = Array.from({ length: 501 }, (_, i) => ({ emit: event(`${i}`) }));
    await strop(uows).through(sendToFirehose({ deliveryStreamName: 'd' })).toArray();
    expect(firehose.commandCalls(PutRecordBatchCommand).map((c) => c.args[0].input.Records?.length)).toEqual([500, 1]);
  });

  it('faults an oversized record and a failed batch', async () => {
    firehose.on(PutRecordBatchCommand).rejects(new Error('down'));
    const errors: Fault[] = [];
    await strop([{ emit: event('1') }, { emit: event('2', { data: 'x'.repeat(300) }) }])
      .through(sendToFirehose({ deliveryStreamName: 'd', maxRecordSize: 300 }))
      .errors((e) => void errors.push(e as Fault))
      .toArray();
    expect(errors.map((e) => e.message)).toEqual([expect.stringContaining('exceeded max: 300'), 'down']);
  });

  it('claim-checks records too large to send, passing uows with nothing to emit', async () => {
    firehose.on(PutRecordBatchCommand).resolves({ FailedPutCount: 0 });
    const claimCheck = memoryClaimCheck();
    await strop([{ emit: event('1') }, {}, { emit: {} as EventEnvelope }, { emit: event('2', { data: 'x'.repeat(500) }) }])
      .through(sendToFirehose({ deliveryStreamName: 'd', maxRecordSize: 400, claimCheck }))
      .toArray();
    expect(JSON.parse(lines(firehose)[1]!)).toMatchObject({ id: '2', s3: { bucket: 'mem', key: '2' } });
    expect(claimCheck.stored.has('2')).toBe(true);
  });
});

describe('FirehoseConnector', () => {
  const firehose = mockClient(FirehoseClient);
  beforeEach(() => {
    firehose.reset();
    clearClients();
  });
  afterEach(() => vi.unstubAllEnvs());

  it('reads the delivery stream from env at each request, and a request can override it', async () => {
    firehose.on(PutRecordBatchCommand).resolves({ FailedPutCount: 0 });
    const connector = new FirehoseConnector();
    vi.stubEnv('DELIVERY_STREAM_NAME', 'late');
    expect(connector.deliveryStreamName).toBe('late');
    await connector.putRecordBatch({ DeliveryStreamName: 'other', Records: [] });
    expect(firehose.commandCalls(PutRecordBatchCommand)[0]?.args[0].input.DeliveryStreamName).toBe('other');
  });

  it('retries failed records and gives up after maxRetries', async () => {
    firehose
      .on(PutRecordBatchCommand)
      .resolvesOnce({ FailedPutCount: 1, RequestResponses: [{ RecordId: '1' }, { ErrorCode: 'Throttled' }] })
      .resolvesOnce({ FailedPutCount: 0, RequestResponses: [{ RecordId: '2' }] });
    const connector = new FirehoseConnector({ deliveryStreamName: 'd', retryConfig: { maxRetries: 1, retryWait: 1 } });
    const records = [1, 2].map((i) => ({ Data: Buffer.from(`${i}`) }));
    expect(await connector.putRecordBatch({ Records: records })).toEqual({
      RequestResponses: [{ RecordId: '1' }, { RecordId: '2' }],
      attempts: 2,
    });
    expect(firehose.commandCalls(PutRecordBatchCommand)[1]?.args[0].input.Records).toEqual([records[1]]);

    firehose.reset();
    firehose.on(PutRecordBatchCommand).resolves({ FailedPutCount: 1 });
    await expect(connector.putRecordBatch({ Records: [records[0]!] })).rejects.toThrow('Failed batch requests');
  });

  it('defaults the retries from env', async () => {
    vi.stubEnv('BATCH_MAX_RETRIES', '0');
    firehose.on(PutRecordBatchCommand).resolves({ FailedPutCount: 1, RequestResponses: [{ ErrorCode: 'x' }] });
    await expect(new FirehoseConnector({ deliveryStreamName: 'd' }).putRecordBatch({ Records: [{ Data: Buffer.from('1') }] })).rejects.toThrow(
      'Failed batch requests',
    );
  });
});
