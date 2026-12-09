import { strop } from 'strop';
import { KinesisClient, PutRecordsCommand } from '@aws-sdk/client-kinesis';
import { mockClient } from 'aws-sdk-client-mock';
import { beforeEach, describe, expect, it } from 'vitest';
import { Fault, clearClients, type EventEnvelope } from '@ryvulet/core';
import { KinesisConnector, publishToKinesis } from '../src/index.ts';

const event = (id: string, extra: object = {}): EventEnvelope => ({ id, type: 'p1', timestamp: 1, ...extra });

describe('publishToKinesis', () => {
  const kinesis = mockClient(KinesisClient);
  beforeEach(() => {
    kinesis.reset();
    clearClients();
  });

  it('publishes keyed by partitionKey, else id, in batches', async () => {
    kinesis.on(PutRecordsCommand).resolves({ FailedRecordCount: 0, Records: [] });
    const out = await strop([{ event: event('1', { partitionKey: 'k1' }) }, { event: event('2') }, {}])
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
    await strop([{ event: event('1') }, { event: event('2', { data: 'x'.repeat(300) }) }])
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
