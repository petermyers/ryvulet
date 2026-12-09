import { strop } from 'strop';
import { PublishCommand, SNSClient } from '@aws-sdk/client-sns';
import { mockClient } from 'aws-sdk-client-mock';
import { beforeEach, describe, expect, it } from 'vitest';
import { Fault, clearClients } from '@ryvulet/core';
import { publishToSns } from '../src/index.ts';

describe('publishToSns', () => {
  const sns = mockClient(SNSClient);
  beforeEach(() => {
    sns.reset();
    clearClients();
  });

  it('publishes each message, in order; uows without one pass through', async () => {
    sns.on(PublishCommand).resolves({ MessageId: 'm' });
    const out = await strop([{ message: { Message: 'a' } }, {}, { message: { Message: 'b', TopicArn: 't2' } }])
      .through(publishToSns({ topicArn: 't1' }))
      .toArray();
    expect(out.map((u) => u.publishResponse?.MessageId)).toEqual(['m', undefined, 'm']);
    expect(sns.commandCalls(PublishCommand).map((c) => c.args[0].input)).toEqual([
      { TopicArn: 't1', Message: 'a' },
      { TopicArn: 't2', Message: 'b' },
    ]);
  });

  it('faults a failed publish', async () => {
    sns.on(PublishCommand).rejects(new Error('down'));
    const errors: Fault[] = [];
    await strop([{ pipeline: 'p', message: { Message: 'a' } }])
      .through(publishToSns())
      .errors((e) => void errors.push(e as Fault))
      .toArray();
    expect(errors[0]?.uow).toMatchObject({ pipeline: 'p', message: { Message: 'a' } });
  });
});
