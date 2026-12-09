import { describe, expect, it, vi } from 'vitest';
import { pipeline, type EventEnvelope } from '@ryvulet/core';
import { cognitoHandler, fromCognito, kebabCase, type CognitoTriggerEvent } from '../src/index.ts';

const event: CognitoTriggerEvent = {
  triggerSource: 'PostConfirmation_ConfirmSignUp',
  userPoolId: 'us-west-2_abc',
  userName: 'jane',
  region: 'us-west-2',
  request: { userAttributes: { email: 'jane@example.com' } },
  response: {},
};

describe('fromCognito', () => {
  it('makes an event of the trigger', async () => {
    const [uow] = await fromCognito(event).toArray();
    expect(uow?.record).toBe(event);
    expect(uow?.event).toEqual({
      id: expect.any(String),
      type: 'aws-cognito-post-confirmation-confirm-sign-up',
      partitionKey: 'jane',
      timestamp: expect.any(Number),
      tags: { region: 'us-west-2', source: 'us-west-2_abc' },
      raw: { userAttributes: { email: 'jane@example.com' } },
    });
    const [custom] = await fromCognito(event, { eventTypePrefix: 'users' }).toArray();
    expect(custom?.event.type).toBe('users-post-confirmation-confirm-sign-up');
  });

  it('kebab-cases trigger sources', () => {
    expect(kebabCase('PreSignUp_SignUp')).toBe('pre-sign-up-sign-up');
    expect(kebabCase('TokenGeneration_HostedAuth')).toBe('token-generation-hosted-auth');
  });
});

describe('cognitoHandler', () => {
  it('runs the rules and answers Cognito with its event', async () => {
    const seen = vi.fn();
    type Events = { 'users-post-confirmation-confirm-sign-up': object };
    const rule = pipeline<Events>()({
      id: 'p',
      eventType: 'users-post-confirmation-confirm-sign-up',
      pipeline: (uows) => uows.tap((u) => seen((u.event as EventEnvelope).type)),
    });
    expect(await cognitoHandler([rule], { eventTypePrefix: 'users' })(event)).toBe(event);
    expect(seen).toHaveBeenCalledWith('users-post-confirmation-confirm-sign-up');
    expect(await cognitoHandler([])(event)).toBe(event);
  });
});
