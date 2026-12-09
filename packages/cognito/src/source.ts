import { randomUUID } from 'node:crypto';
import { strop, type Stream } from 'strop';
import { decode, handler, type EventEnvelope, type HandlerOptions, type Rule, type SourceUow, type Uow } from '@ryvulet/core';

/**
 * A Cognito user pool trigger event (only the fields used, plus the rest):
 * https://docs.aws.amazon.com/cognito/latest/developerguide/cognito-user-pools-working-with-lambda-triggers.html
 */
export interface CognitoTriggerEvent {
  triggerSource: string;
  userPoolId: string;
  userName: string;
  region: string;
  request: Record<string, unknown>;
  response?: Record<string, unknown>;
  [key: string]: unknown;
}

/** Options for {@link fromCognito}. */
export interface FromCognitoOptions {
  /** Default `aws-cognito`. */
  eventTypePrefix?: string;
}

/**
 * The single uow for a Cognito trigger: an event typed `<prefix>-<trigger source>` in
 * kebab case (`PostConfirmation_ConfirmSignUp` → `aws-cognito-post-confirmation-confirm-sign-up`),
 * keyed by the user name, with the trigger's `request` as `raw`.
 */
export function fromCognito(event: CognitoTriggerEvent, options: FromCognitoOptions = {}): Stream<SourceUow<EventEnvelope, CognitoTriggerEvent>> {
  const { eventTypePrefix = 'aws-cognito' } = options;
  return strop([event]).map((record) =>
    decode(record, () => ({
      id: randomUUID(),
      type: `${eventTypePrefix}-${kebabCase(record.triggerSource)}`,
      partitionKey: record.userName,
      timestamp: Date.now(),
      tags: { region: record.region, source: record.userPoolId },
      raw: { ...record.request },
    })),
  );
}

/**
 * A handler for a Cognito trigger: runs the rules, then answers Cognito with its event, as it
 * requires (a trigger that answers anything else fails the user's sign-up or sign-in).
 */
export function cognitoHandler(
  rules: readonly Rule<Uow<EventEnvelope>>[],
  options: Omit<HandlerOptions<CognitoTriggerEvent, CognitoTriggerEvent>, 'respond'> & FromCognitoOptions = {},
): (event: CognitoTriggerEvent, context?: unknown) => Promise<CognitoTriggerEvent> {
  const { eventTypePrefix, ...rest } = options;
  const source = eventTypePrefix === undefined ? fromCognito : (event: CognitoTriggerEvent) => fromCognito(event, { eventTypePrefix });
  return handler(source, rules, { ...rest, respond: (event: CognitoTriggerEvent) => event });
}

/** `PostConfirmation_ConfirmSignUp` → `post-confirmation-confirm-sign-up`. */
export function kebabCase(s: string): string {
  return s
    .replace(/([a-z0-9])([A-Z])/g, '$1 $2')
    .split(/[^A-Za-z0-9]+/)
    .filter(Boolean)
    .map((w) => w.toLowerCase())
    .join('-');
}
