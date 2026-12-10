# Faults

## How faults work

A stream processor can't stop for one bad event: the events behind it would wait, and the
platform would redeliver the whole batch, again and again. So when processing one uow
fails, ryvulet sets it aside as a `Fault` and carries on with the rest. At the end of the
invocation, each fault is published as a `fault` event, and the invocation succeeds.

In a flavor, an error from any of your callbacks (`toUpdateRequest`, `toEvent`, ...) or
from its requests is a fault for that uow. Here one event of three fails:

```ts
import { strop, type Stream } from 'strop';
import { assemble, faulty, pipeline, type PublishUow, type SourceUow } from '@ryvulet/core';

type Events = { 'thing-submitted': { thing: { id: string } } };

const published: string[] = [];
const publish = <U extends PublishUow>(uows: Stream<U>): Stream<U> => uows.tap((uow) => void published.push(uow.emit?.type ?? ''));

const rule = pipeline<Events>()({
  id: 'p1',
  eventType: 'thing-submitted',
  pipeline: (uows) =>
    uows
      .map((uow) =>
        faulty(uow, (u) => {
          if (u.event.thing.id === 'bad') throw new Error('not a valid thing');
          return u;
        }),
      )
      .parallel(4),
});

const event = (id: string): SourceUow => {
  const submitted = { id, type: 'thing-submitted', timestamp: 1, thing: { id } };
  return { record: {}, event: submitted };
};
const done = await assemble(strop([event('a'), event('bad'), event('c')]), [rule], { publish }).toArray();
done.map((uow) => uow.event.id); // => ['a', 'c']
published; // => ['fault']
```

Faults are published with the handler's `publish` option, else the default set with
`setDefaultPublish`. With neither, an invocation with faults fails instead.

## Fault events

A fault event has the same shape as aws-lambda-stream's, so the same fault monitoring
and resubmission tooling works:

```json
{
  "id": "...",
  "type": "fault",
  "timestamp": 1733800000000,
  "partitionKey": "...",
  "tags": { "functionname": "my-service-dev-listener", "pipeline": "p1" },
  "err": { "name": "Error", "message": "not a valid thing", "stack": "..." },
  "uow": { "pipeline": "p1", "record": { "...": "the Lambda record" }, "event": { "...": "" } }
}
```

The `uow` keeps the original Lambda record, so the event can be resubmitted once the cause
is fixed. Encrypted fields are redacted, and a fault too large to publish keeps only the record(s).
A fault for a batched request carries the batch: `uow.batch`.

## Faults in your own code

In a custom pipeline or step, run the work for each uow inside `faulty(uow, f)`: whatever
`f` throws becomes a fault carrying that uow. `faultyStep(uows, parallel, f)` is the same,
`parallel` at a time. For a request that sends many uows at once, use
`faulty({ batch }, f)`, so the fault carries the batch (see
[Batching and unbatching](#guide-batching-and-unbatching)).

An error that isn't a `Fault`, thrown outside `faulty`, fails the whole invocation, and
the platform retries the batch. Keep that for failures retrying can fix.

## Validating events

The events map types your rules, but nothing checks the data that arrives against it. To
check, give schemas from any validator that implements
[Standard Schema](https://standardschema.dev) (zod, valibot, arktype). Data that doesn't
match is a fault, carrying the original record and every issue, before any rule sees it.
Data that matches continues with the schema's output, so coercions and defaults apply.

For changes to your own table, validate the items, by entity: `fromDynamodb`'s `schemas`
checks the `new` and `old` images of every change to that entity, so one schema covers its
created, updated and deleted events.

```ts
import { handler } from '@ryvulet/core';
import { fromDynamodb, type DynamoDBStreamEvent } from '@ryvulet/dynamodb';
import { z } from 'zod';

const ThingItem = z.object({
  pk: z.string(),
  sk: z.literal('thing'),
  discriminator: z.literal('thing'),
  name: z.string(),
  status: z.enum(['SUBMITTED', 'APPROVED', 'REJECTED']).optional(),
  timestamp: z.number(),
});
const ElementItem = z.object({ pk: z.string(), sk: z.string(), discriminator: z.literal('element'), name: z.string() });

export const trigger = handler(
  (event: DynamoDBStreamEvent) => fromDynamodb(event, { schemas: { thing: ThingItem, element: ElementItem } }),
  [/* rules */],
);
```

For events from other services, validate the payload, by event type, with the handler's
`schemas`. Types with the same payload share a schema, and `EventSchemas<Events>` checks
that each schema outputs the payload its type declares:

```ts
import { handler, type EventSchemas } from '@ryvulet/core';
import { fromSqsEvent } from '@ryvulet/sqs';
import { z } from 'zod';

const Thing = z.object({ id: z.string(), name: z.string() });
type Events = {
  'thing-submitted': { thing: z.infer<typeof Thing> };
  'thing-approved': { thing: z.infer<typeof Thing> };
};

const ThingPayload = z.object({ thing: Thing });
const schemas: EventSchemas<Events> = { 'thing-submitted': ThingPayload, 'thing-approved': ThingPayload };

export const listener = handler(fromSqsEvent, [/* rules */], { schemas });
```

Types and entities without a schema aren't validated.

## Retrying instead of faulting

Some failures are worth retrying rather than faulting: throttling, timeouts, a service
having a bad minute. The AWS SDK already retries those (up to 11 attempts with backoff).
If they still fail, setting `STREAM_RETRY_ENABLED=true` makes them fail the invocation, so
the platform retries the batch, instead of becoming faults. For your own rule on which
errors to retry, pass `retryable`:

```ts
import { handler, isRetryableError } from '@ryvulet/core';
import { fromEventBridge, publishToEventBridge, type EventBridgeEvent } from '@ryvulet/eventbridge';

export const listener = handler((event: EventBridgeEvent) => fromEventBridge(event), [], {
  publish: publishToEventBridge(),
  retryable: (error) => isRetryableError(error) || (error instanceof Error && error.message.includes('locked')),
});
```

Retrying a batch reprocesses its earlier events too, so keep your writes idempotent:
`timestampCondition` for updates, event ids as keys.
