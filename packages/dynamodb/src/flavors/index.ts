import type { EventMap } from '@ryvulet/core';
import { cdc } from './cdc.ts';
import { collect } from './collect.ts';
import { correlate } from './correlate.ts';
import { evaluate } from './evaluate.ts';
import { job } from './job.ts';
import { materialize } from './materialize.ts';
import { update } from './update.ts';

/** The DynamoDB flavors, typed for a service's events: `const { materialize, cdc } = dynamodb<Events>()`. */
export function dynamodb<M extends EventMap>(): {
  cdc: ReturnType<typeof cdc<M>>;
  collect: ReturnType<typeof collect<M>>;
  correlate: ReturnType<typeof correlate<M>>;
  evaluate: ReturnType<typeof evaluate<M>>;
  job: ReturnType<typeof job<M>>;
  materialize: ReturnType<typeof materialize<M>>;
  update: ReturnType<typeof update<M>>;
} {
  return {
    cdc: cdc<M>(),
    collect: collect<M>(),
    correlate: correlate<M>(),
    evaluate: evaluate<M>(),
    job: job<M>(),
    materialize: materialize<M>(),
    update: update<M>(),
  };
}
