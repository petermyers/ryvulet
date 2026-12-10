import {
  ActionAfterCompletion,
  CreateScheduleCommand,
  SchedulerClient,
  type CreateScheduleCommandInput,
  type CreateScheduleCommandOutput,
  type Target,
} from '@aws-sdk/client-scheduler';
import type { Stream } from 'strop';
import { cachedClient, clientConfig, ratelimited, requestStep, type ClientOptions, type FaultUow, type RateOptions } from '@ryvulet/core';

/**
 * A schedule to create. The target's `Arn` and `RoleArn` and the `KmsKeyArn` default to the
 * connector's; `ActionAfterCompletion` defaults to `DELETE`, so a one-time schedule cleans
 * itself up.
 */
export type ScheduleRequest = Omit<CreateScheduleCommandInput, 'Target'> & {
  Target: Omit<Target, 'Arn' | 'RoleArn'> & Partial<Pick<Target, 'Arn' | 'RoleArn'>>;
};

/** Options for {@link SchedulerConnector}. */
export interface SchedulerConnectorOptions extends ClientOptions {
  /** The default target (default: env `BUS_ARN`, read at each request). */
  busArn?: string;
  /** The default role the scheduler assumes to reach the target (default: env `SCHEDULER_ROLE_ARN`). */
  roleArn?: string;
  /** The default key to encrypt schedules with (default: env `MASTER_KEY_ARN`). */
  kmsKeyArn?: string;
}

/** An EventBridge Scheduler client. */
export class SchedulerConnector {
  readonly #options: SchedulerConnectorOptions;
  readonly #client: SchedulerClient;

  constructor(options: SchedulerConnectorOptions = {}) {
    this.#options = options;
    const config = clientConfig('scheduler', options);
    this.#client = cachedClient('scheduler', config, () => new SchedulerClient(config));
  }

  /** Create a schedule, filling in the defaults. */
  schedule(request: ScheduleRequest): Promise<CreateScheduleCommandOutput> {
    const env = process.env;
    return this.#client.send(
      new CreateScheduleCommand({
        ...request,
        Target: {
          ...request.Target,
          Arn: request.Target.Arn ?? this.#options.busArn ?? env['BUS_ARN'],
          RoleArn: request.Target.RoleArn ?? this.#options.roleArn ?? env['SCHEDULER_ROLE_ARN'],
        },
        ActionAfterCompletion: request.ActionAfterCompletion ?? ActionAfterCompletion.DELETE,
        KmsKeyArn: request.KmsKeyArn ?? this.#options.kmsKeyArn ?? env['MASTER_KEY_ARN'],
      }),
    );
  }
}

/** Options for {@link scheduleEvent}. */
export interface ScheduleEventOptions extends SchedulerConnectorOptions, RateOptions {
  /** Concurrent requests (default: env `SCHEDULER_PARALLEL`, `PARALLEL`, else 4). */
  parallel?: number;
}

/**
 * Create a schedule for each uow's `scheduleRequest` (uows without one pass through),
 * adding `scheduleResponse`: e.g. to publish an event to the bus at a later time.
 */
export function scheduleEvent(
  options: ScheduleEventOptions = {},
): <U extends { readonly scheduleRequest?: ScheduleRequest | undefined } & FaultUow>(
  uows: Stream<U>,
) => Stream<U & { readonly scheduleResponse?: CreateScheduleCommandOutput }> {
  const connector = new SchedulerConnector(options);
  const parallel = options.parallel ?? (Number(process.env['SCHEDULER_PARALLEL']) || Number(process.env['PARALLEL']) || 4);
  const step = requestStep('scheduleRequest', 'scheduleResponse', (r: ScheduleRequest) => connector.schedule(r), parallel);
  return (uows) => step(ratelimited(uows, options));
}
