# Custom pipelines and flavors

## Custom pipelines

When no flavor fits, write the pipeline yourself with `pipeline`. It's a rule like any
other: it runs alongside the flavors, gets its own copy of the uows, and a thrown error
(or one from a `faulty` step) faults just that uow.

Over typed events, the pipeline gets only the rule's events, narrowed like a flavor's:

```ts
import { assemble, pipeline } from '@ryvulet/core';
import { fromSqsEvent, toSqsEventRecords } from '@ryvulet/sqs';

type Events = { 'thing-submitted': { thing: { id: string } }; 'thing-deleted': { reason: string } };
const custom = pipeline<Events>();

const ids: string[] = [];
const rule = custom({
  id: 'audit',
  eventType: 'thing-submitted',
  pipeline: (uows) => uows.tap((uow) => void ids.push(uow.event.thing.id)),
});

const events = toSqsEventRecords([
  { id: '1', type: 'thing-submitted', timestamp: 1, thing: { id: 'a' } },
  { id: '2', type: 'thing-deleted', timestamp: 2, reason: 'no longer needed' },
]);
await assemble(fromSqsEvent(events), [rule]).done();
ids; // => ['a']
```

Record-only sources (`fromSqs`, `fromSns`, `fromS3`, `fromSqsSnsS3`) give uows with just
the Lambda record, for messages that aren't events: commands, work items, notifications
from other systems. Their pipelines are typed by the record:

```ts
import { assemble, faulty, pipeline } from '@ryvulet/core';
import { fromSqs, toSqsRecords, type SqsRecord } from '@ryvulet/sqs';

const sizes: number[] = [];
const rule = pipeline<SqsRecord>({
  id: 'work',
  pipeline: (uows) =>
    uows
      .map((uow) => faulty(uow, (u) => (sizes.push(u.record.body.length), u)))
      .parallel(4),
});
await assemble(fromSqs(toSqsRecords([{ body: 'one' }, { body: 'three' }])), [rule]).done();
sizes; // => [3, 5]
```

Given straight to `handler`, a record pipeline takes its record type from the source, so
`pipeline<SqsRecord>` can be just `pipeline`:
`handler(fromSqs, [pipeline({ id, pipeline: (uows) => ... })])`.

## Writing a flavor

When you find yourself writing the same custom pipeline for many rules, make it a flavor.
A flavor is a function that takes a rule and returns a `Rule`, built from the same parts
as the flavors that ship:

- `onEvents` filters the uows on the rule's `eventType` and `filters`, and narrows
  `uow.event` to the rule's events.
- `commonSteps` applies `compact` and `splitOn`, if the rule asks for them.
- `faultyStep` runs your callbacks, `parallel` at a time, turning their errors into faults.
- A sink or query step sends the request (here `fetchHttp`).
- `toRule` wraps the pipeline, with the flavor's name.

Bind it to a service's events with a builder, like the service packages do. Here, a
flavor that posts a webhook for each event:

```ts
import type { Stream } from 'strop';
import {
  commonSteps,
  faultyStep,
  fetchHttp,
  onEvents,
  parallelOf,
  toRule,
  type BaseRule,
  type CommonSteps,
  type EventEnvelope,
  type EventMap,
  type EventTypeMatcher,
  type Matched,
  type Rule,
  type Stepped,
  type Uow,
} from '@ryvulet/core';

type In<M extends EventMap, ET, S> = Stepped<Uow<Matched<M, ET>>, S>;

export interface WebhookRule<M extends EventMap, ET extends EventTypeMatcher<M>, S = never>
  extends BaseRule<M, ET>,
    CommonSteps<Uow<Matched<M, ET>>, S> {
  url: string;
  /** The body to post, if any. */
  toBody: (uow: In<M, ET, S>) => object | undefined;
}

export function webhook<M extends EventMap>(): <const ET extends EventTypeMatcher<M>, S = never>(rule: WebhookRule<M, ET, S>) => Rule {
  return <const ET extends EventTypeMatcher<M>, S = never>(rule: WebhookRule<M, ET, S>) => {
    const parallel = parallelOf(rule);
    const post = fetchHttp({ parallel });
    return toRule('webhook', rule, (uows: Stream<Uow<EventEnvelope>>) =>
      faultyStep(commonSteps(onEvents(uows, rule), rule), parallel, (u) => {
        const body = rule.toBody(u);
        return { ...u, fetchRequest: body && { url: rule.url, method: 'POST', body: JSON.stringify(body) } };
      }).through(post),
    );
  };
}

// In a service:
type Events = { 'order-shipped': { order: { id: string; trackingNumber: string } } };

export const notifyPartner = webhook<Events>()({
  id: 'partner-shipped',
  eventType: 'order-shipped',
  url: 'https://partner.example.com/hooks/shipped',
  toBody: (uow) => ({ order: uow.event.order.id, tracking: uow.event.order.trackingNumber }),
});
```

## Writing a step

Most sinks and queries are a `requestStep`: it reads a request from a field of each uow,
sends it, and adds the response under another field. Uows without a request pass through,
and a failed request is a fault for its uow. Wrap any client this way, and use the step in
a custom pipeline or flavor with `through`:

```ts
import { strop } from 'strop';
import { requestStep } from '@ryvulet/core';

type TranslateRequest = { text: string; to: string };
const translate = async (request: TranslateRequest) => ({ text: `${request.text} (${request.to})` });

const translateStep = requestStep('translateRequest', 'translateResponse', translate, 4);

const out = await strop([{ translateRequest: { text: 'hello', to: 'fr' } }, {}])
  .through(translateStep)
  .toArray();
out.map((uow) => uow.translateResponse?.text); // => ['hello (fr)', undefined]
```

The field names are part of the step's type: a pipeline can only use `translateStep` on
uows that may have a `translateRequest`, and later steps see `translateResponse` typed.
