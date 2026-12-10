import { strop } from 'strop';
import { CreateScheduleCommand, SchedulerClient } from '@aws-sdk/client-scheduler';
import { mockClient } from 'aws-sdk-client-mock';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { Fault, clearClients } from '@ryvulet/core';
import { scheduleEvent, type ScheduleRequest } from '../src/index.ts';

const request: ScheduleRequest = {
  Name: 's1',
  ScheduleExpression: 'at(2026-12-31T00:00:00)',
  FlexibleTimeWindow: { Mode: 'OFF' },
  Target: { Input: '{"type":"reminder"}' },
};

describe('scheduleEvent', () => {
  const scheduler = mockClient(SchedulerClient);
  beforeEach(() => {
    scheduler.reset();
    clearClients();
  });
  afterEach(() => vi.unstubAllEnvs());

  it('creates a schedule for each scheduleRequest, defaulting the target, role and key from env', async () => {
    scheduler.on(CreateScheduleCommand).resolves({ ScheduleArn: 'arn:s1' });
    vi.stubEnv('BUS_ARN', 'arn:bus');
    vi.stubEnv('SCHEDULER_ROLE_ARN', 'arn:role');
    vi.stubEnv('MASTER_KEY_ARN', 'arn:key');
    const out = await strop([{ scheduleRequest: request }, {}]).through(scheduleEvent()).toArray();
    expect(out).toEqual([{ scheduleRequest: request, scheduleResponse: { ScheduleArn: 'arn:s1' } }, {}]);
    expect(scheduler.commandCalls(CreateScheduleCommand)[0]?.args[0].input).toEqual({
      ...request,
      Target: { Input: '{"type":"reminder"}', Arn: 'arn:bus', RoleArn: 'arn:role' },
      ActionAfterCompletion: 'DELETE',
      KmsKeyArn: 'arn:key',
    });
  });

  it('prefers the request, then the options, over env', async () => {
    scheduler.on(CreateScheduleCommand).resolves({});
    vi.stubEnv('BUS_ARN', 'arn:bus');
    const own = { ...request, Target: { Arn: 'arn:mine', RoleArn: 'arn:myrole' }, ActionAfterCompletion: 'NONE' as const, KmsKeyArn: 'arn:mykey' };
    await strop([{ scheduleRequest: own }, { scheduleRequest: request }])
      .through(scheduleEvent({ busArn: 'arn:optbus', roleArn: 'arn:optrole', kmsKeyArn: 'arn:optkey', parallel: 1 }))
      .toArray();
    expect(scheduler.commandCalls(CreateScheduleCommand).map((c) => c.args[0].input)).toMatchObject([
      { Target: { Arn: 'arn:mine', RoleArn: 'arn:myrole' }, ActionAfterCompletion: 'NONE', KmsKeyArn: 'arn:mykey' },
      { Target: { Arn: 'arn:optbus', RoleArn: 'arn:optrole' }, KmsKeyArn: 'arn:optkey' },
    ]);
  });

  it('faults a failed request', async () => {
    scheduler.on(CreateScheduleCommand).rejects(new Error('down'));
    const errors: Error[] = [];
    await strop([{ scheduleRequest: request }]).through(scheduleEvent()).errors((e) => void errors.push(e)).toArray();
    expect(errors[0]).toBeInstanceOf(Fault);
  });
});
