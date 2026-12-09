import { strop } from 'strop';
import { SQSClient, SendMessageBatchCommand } from '@aws-sdk/client-sqs';
import { mockClient } from 'aws-sdk-client-mock';
import { beforeEach, describe, expect, it } from 'vitest';
import { Fault, clearClients } from '@ryvulet/core';
import { SqsConnector, sendToSqs } from '../src/index.ts';

const msg = (id: string, body = id) => ({ pipeline: 'p', message: { Id: id, MessageBody: body } });

describe('sendToSqs', () => {
  const sqs = mockClient(SQSClient);
  beforeEach(() => {
    sqs.reset();
    clearClients();
  });

  it('batches and sends; uows without a message pass through', async () => {
    sqs.on(SendMessageBatchCommand).resolves({ Successful: [], Failed: [] });
    const out = await strop([msg('1'), { pipeline: 'p' }, msg('2'), msg('3')])
      .through(sendToSqs({ queueUrl: 'q', batchSize: 2 }))
      .toArray();
    expect(out).toHaveLength(4);
    const calls = sqs.commandCalls(SendMessageBatchCommand).map((c) => c.args[0].input);
    expect(calls.map((c) => c.Entries?.map((e) => e.Id))).toEqual([['1', '2'], ['3']]);
    expect(calls[0]?.QueueUrl).toBe('q');
    expect(out.map((u) => u.sendMessageBatchResponse?.attempts)).toEqual([undefined, 1, 1, 1]);
    expect(out[1]?.sendMessageBatchResponse).toEqual({ Successful: [], attempts: 1 });
  });

  it('faults oversized messages and failed batches', async () => {
    sqs.on(SendMessageBatchCommand).rejects(new Error('down'));
    const errors: Fault[] = [];
    await strop([msg('1'), msg('2', 'x'.repeat(200))])
      .through(sendToSqs({ maxPayloadSize: 100 }))
      .errors((e) => void errors.push(e as Fault))
      .toArray();
    expect(errors.map((e) => e.message)).toEqual([expect.stringContaining('exceeded max: 100'), 'down']);
    expect(errors[1]?.uow).toMatchObject({ batch: [{ message: { Id: '1' } }] });
  });
});

describe('SqsConnector', () => {
  const sqs = mockClient(SQSClient);
  beforeEach(() => {
    sqs.reset();
    clearClients();
  });

  it('retries failed messages and gives up after maxRetries', async () => {
    sqs.on(SendMessageBatchCommand)
      .resolvesOnce({ Successful: [{ Id: '1', MessageId: 'a', MD5OfMessageBody: '' }], Failed: [{ Id: '2', Code: 'x', SenderFault: false }] })
      .resolvesOnce({ Successful: [{ Id: '2', MessageId: 'b', MD5OfMessageBody: '' }] });
    const connector = new SqsConnector({ queueUrl: 'q', retryConfig: { maxRetries: 1, retryWait: 1 } });
    const result = await connector.sendMessageBatch({ Entries: [{ Id: '1', MessageBody: '1' }, { Id: '2', MessageBody: '2' }] });
    expect(result.Successful.map((s) => s.Id)).toEqual(['1', '2']);
    expect(result.attempts).toBe(2);
    expect(sqs.commandCalls(SendMessageBatchCommand)[1]?.args[0].input.Entries).toEqual([{ Id: '2', MessageBody: '2' }]);

    sqs.reset();
    sqs.on(SendMessageBatchCommand).resolves({ Failed: [{ Id: '1', Code: 'x', SenderFault: false }] });
    await expect(connector.sendMessageBatch({ Entries: [{ Id: '1', MessageBody: '1' }] })).rejects.toThrow('Failed batch requests');
  });
});
