import { strop } from 'strop';
import { KinesisClient, PutRecordsCommand } from '@aws-sdk/client-kinesis';
import { mockClient } from 'aws-sdk-client-mock';
import { beforeEach, describe, expect, it } from 'vitest';
import { Fault, clearClients, type EventEnvelope } from '@ryvulet/core';
import { KinesisConnector, publishToKinesis } from '../src/index.ts';
import { memoryClaimCheck } from '../../core/test/helpers.ts';

const event = (id: string, extra: object = {}): EventEnvelope => ({ id, type: 'p1', timestamp: 1, ...extra });

describe('publishToKinesis', () => {
  const kinesis = mockClient(KinesisClient);
  beforeEach(() => {
    kinesis.reset();
    clearClients();
  });

  it('publishes keyed by partitionKey, else id, in batches', async () => {
    kinesis.on(PutRecordsCommand).resolves({ FailedRecordCount: 0, Records: [] });
    const out = await strop([{ emit: event('1', { partitionKey: 'k1' }) }, { emit: event('2') }, {}])
      .through(publishToKinesis({ streamName: 's1', batchSize: 2 }))
      .toArray();
    expect(out).toHaveLength(3);
    const input = kinesis.commandCalls(PutRecordsCommand)[0]?.args[0].input;
    expect(input?.StreamName).toBe('s1');
    expect(input?.Records?.map((r) => r.PartitionKey)).toEqual(['k1', '2']);
    expect(JSON.parse(Buffer.from(input?.Records?.[0]?.Data ?? []).toString())).toMatchObject({ id: '1', tags: { pipeline: 'undefined' } });
  });

  it('faults an oversized record and a failed batch', async () => {
    kinesis.on(PutRecordsCommand).rejects(new Error('down'));
    const errors: Fault[] = [];
    await strop([{ emit: event('1') }, { emit: event('2', { data: 'x'.repeat(300) }) }])
      .through(publishToKinesis({ maxRecordSize: 300 }))
      .errors((e) => void errors.push(e as Fault))
      .toArray();
    expect(errors.map((e) => e.message)).toEqual([expect.stringContaining('exceeded max: 300'), 'down']);
  });
});

describe('KinesisConnector', () => {
  const kinesis = mockClient(KinesisClient);
  beforeEach(() => {
    kinesis.reset();
    clearClients();
  });

  it('retries failed records and gives up after maxRetries', async () => {
    kinesis
      .on(PutRecordsCommand)
      .resolvesOnce({ FailedRecordCount: 1, Records: [{ SequenceNumber: '1' }, { ErrorCode: 'Throttled' }] })
      .resolvesOnce({ FailedRecordCount: 0, Records: [{ SequenceNumber: '2' }] });
    const connector = new KinesisConnector({ streamName: 's', retryConfig: { maxRetries: 1, retryWait: 1 } });
    const records = [1, 2].map((i) => ({ Data: Buffer.from(`${i}`), PartitionKey: `${i}` }));
    expect(await connector.putRecords({ Records: records })).toEqual({
      Records: [{ SequenceNumber: '1' }, { SequenceNumber: '2' }],
      attempts: 2,
    });
    expect(kinesis.commandCalls(PutRecordsCommand)[1]?.args[0].input.Records).toEqual([records[1]]);

    kinesis.reset();
    kinesis.on(PutRecordsCommand).resolves({ FailedRecordCount: 1, Records: [{ ErrorCode: 'x' }] });
    await expect(connector.putRecords({ Records: [records[0]!] })).rejects.toThrow('Failed batch requests');
  });
});

describe('publishToKinesis: claim checks', () => {
  const kinesis = mockClient(KinesisClient);
  beforeEach(() => {
    kinesis.reset();
    clearClients();
  });

  it('claim-checks records too large to publish, passing uows without an event', async () => {
    kinesis.on(PutRecordsCommand).resolves({ FailedRecordCount: 0, Records: [] });
    const claimCheck = memoryClaimCheck();
    const out = await strop([{ emit: event('1') }, {}, { emit: {} as EventEnvelope }, { emit: event('2', { data: 'x'.repeat(500) }) }])
      .through(publishToKinesis({ maxRecordSize: 400, claimCheck }))
      .toArray();
    expect(out).toHaveLength(4);
    const data = kinesis.commandCalls(PutRecordsCommand).flatMap((c) => c.args[0].input.Records ?? []).map((r) => JSON.parse(Buffer.from(r.Data ?? []).toString()));
    expect(data[1]).toMatchObject({ id: '2', s3: { bucket: 'mem', key: '2' } });
    expect(claimCheck.stored.has('2')).toBe(true);
  });

  it('KinesisConnector: a response without Records', async () => {
    kinesis.on(PutRecordsCommand).resolves({ FailedRecordCount: 0 });
    expect(await new KinesisConnector({ streamName: 's' }).putRecords({ Records: [{ Data: Buffer.from('1'), PartitionKey: '1' }] })).toEqual({
      Records: [],
      attempts: 1,
    });
  });
});
