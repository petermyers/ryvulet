import { strop } from 'strop';
import { SQSClient, SendMessageBatchCommand } from '@aws-sdk/client-sqs';
import { PublishCommand, SNSClient } from '@aws-sdk/client-sns';
import { mockClient } from 'aws-sdk-client-mock';
import { beforeEach, describe, expect, it } from 'vitest';
import { assemble, clearClients, sendMessages, type SourceUow } from '@ryvulet/core';
import { publishToSns } from '@ryvulet/sns';
import { sendToSqs } from '../src/index.ts';

type Events = { 'thing-submitted': { thing: { id: string; email: string } } };
const send = sendMessages<Events>();

const source = () =>
  strop<SourceUow>([
    { record: 1, event: { id: '1', type: 'thing-submitted', timestamp: 1, thing: { id: 't1', email: 'a@example.com' } } as never },
    { record: 2, event: { id: '2', type: 'other', timestamp: 2 } },
  ]);

describe('sendMessages', () => {
  const sqs = mockClient(SQSClient);
  const sns = mockClient(SNSClient);
  beforeEach(() => {
    sqs.reset();
    sns.reset();
    clearClients();
  });

  it('sends a message per matching event through SQS', async () => {
    sqs.on(SendMessageBatchCommand).resolves({ Successful: [] });
    const rule = send({
      id: 'sm1',
      eventType: 'thing-submitted',
      send: sendToSqs({ queueUrl: 'q' }),
      toMessage: (uow) => ({ Id: uow.event.id, MessageBody: JSON.stringify({ to: uow.event.thing.email }) }),
    });
    await assemble(source(), [rule]).done();
    expect(sqs.commandCalls(SendMessageBatchCommand)[0]?.args[0].input.Entries).toEqual([{ Id: '1', MessageBody: '{"to":"a@example.com"}' }]);
  });

  it('or through SNS', async () => {
    sns.on(PublishCommand).resolves({ MessageId: 'm' });
    const rule = send({
      id: 'sm2',
      eventType: 'thing-submitted',
      send: publishToSns({ topicArn: 't' }),
      toMessage: async (uow) => ({ Message: `submitted ${uow.event.thing.id}`, Subject: 'Submitted' }),
    });
    await assemble(source(), [rule]).done();
    expect(sns.commandCalls(PublishCommand)[0]?.args[0].input).toEqual({ TopicArn: 't', Message: 'submitted t1', Subject: 'Submitted' });
  });

  it("types the message by the sender", () => {
    // @ts-expect-error an SQS message needs Id and MessageBody
    send({ id: 'x', eventType: 'thing-submitted', send: sendToSqs(), toMessage: () => ({ Message: 'sns-shaped' }) });
  });
});
