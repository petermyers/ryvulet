# ryvulet

Typed event stream processing for AWS Lambda: a TypeScript port of
[aws-lambda-stream](https://github.com/jgilbert01/aws-lambda-stream), built on
[strop](https://petermyers.github.io/strop/). Your service declares its domain events once,
and every rule, flavor and step is typed against them.

```sh
npm install @ryvulet/core @ryvulet/dynamodb @ryvulet/eventbridge
npm install @aws-sdk/client-dynamodb @aws-sdk/lib-dynamodb @aws-sdk/util-dynamodb @aws-sdk/client-eventbridge
```

ryvulet requires **Node 26+**. Each AWS service has its own package, which takes the AWS
SDK v3 client it uses as a peer dependency (so you control its version, and Lambda bundles
only what you use).

## A listener and a trigger

A service's events are a map from event type to payload. A *rule* picks the events it
handles and says what to do with them; a *flavor* (`materialize`, `cdc`, ...) is a ready-made
pipeline for a common job. A handler runs a source's events through every rule.

```ts
import { handler } from '@ryvulet/core';
import { dynamodb, fromDynamodb, timestampCondition, updateExpression, type DynamoDBStreamEvent } from '@ryvulet/dynamodb';
import { fromEventBridge, publishToEventBridge, type EventBridgeEvent } from '@ryvulet/eventbridge';

type Thing = { id: string; name: string };
type ThingItem = { pk: string; sk: string; name: string; timestamp: number };

type Events = {
  'thing-submitted': { thing: Thing };
  'thing-approved': { thing: Thing };
  // change events from the service's table (see fromDynamodb)
  'thing-created': { raw: { new: ThingItem } };
  'thing-updated': { raw: { new: ThingItem; old: ThingItem } };
};

const { materialize, cdc } = dynamodb<Events>();

// Listener: save submitted things in the service's table.
export const listener = handler(
  (event: EventBridgeEvent) => fromEventBridge(event),
  [
    materialize({
      id: 'm1',
      eventType: 'thing-submitted', // uow.event is typed as a thing-submitted event
      toUpdateRequest: (uow) => ({
        Key: { pk: uow.event.thing.id, sk: 'thing' },
        ...updateExpression({ name: uow.event.thing.name, timestamp: uow.event.timestamp, latched: true }),
        ...timestampCondition(),
      }),
    }),
  ],
  { publish: publishToEventBridge() }, // publishes fault events
);

// Trigger: publish an event when a thing changes (but not when the listener changed it).
export const trigger = handler(
  (event: DynamoDBStreamEvent) => fromDynamodb(event),
  [
    cdc({
      id: 't1',
      eventType: ['thing-created', 'thing-updated'],
      publish: publishToEventBridge(),
      toEvent: (uow) => ({ type: 'thing-approved', thing: { id: uow.event.raw.new.pk, name: uow.event.raw.new.name } }),
    }),
  ],
  { publish: publishToEventBridge() },
);
```

A rule's `eventType` narrows the events it sees: a type or a list of types gives exactly
those events, so `uow.event.thing` above is typed. A `RegExp` or a function can't be narrowed
and gives every event of the service. Emitting an event type the service doesn't declare, or
a payload that doesn't match its type, is a type error.

## Units of work

Each event moves through a pipeline as a *unit of work* (uow): `{ record, event, pipeline }`,
plus whatever each step adds (`updateRequest`, `queryResponse`, `emit`, ...). Steps return
new uows; nothing is mutated. `uow.event` is always the event that triggered the work, and
publishers publish `uow.emit`.

## Faults

When processing one event fails, that uow becomes a *fault*: the other events carry on, and
at the end of the invocation a `fault` event is published, carrying the error and the record
so it can be resubmitted. Any other error fails the invocation, so Lambda retries the batch.
With `STREAM_RETRY_ENABLED=true`, throttling and transient AWS errors also fail the invocation
instead of becoming faults.

```ts
import { assemble, type EventEnvelope, type Publisher } from '@ryvulet/core';
import { dynamodb } from '@ryvulet/dynamodb';
import { strop } from 'strop';

type Events = { 'thing-submitted': { thing: { id: string } } };
const { cdc } = dynamodb<Events>();

// A publisher that records what it is given, instead of sending it to a bus.
const published: EventEnvelope[] = [];
const publish: Publisher = (uows) => uows.tap((u) => void (u.emit && published.push(u.emit)));

const rule = cdc({
  id: 'c1',
  eventType: 'thing-submitted',
  publish,
  toEvent: (uow) => {
    if (uow.event.thing.id === 'bad') throw new Error('cannot map');
    return { type: 'thing-submitted', thing: uow.event.thing };
  },
});
const source = strop([
  { record: 'r1', event: { id: '1', type: 'thing-submitted', timestamp: 1, thing: { id: 'ok' } } },
  { record: 'r2', event: { id: '2', type: 'thing-submitted', timestamp: 2, thing: { id: 'bad' } } },
]);
await assemble(source, [rule], { publish }).done();
published.map((e) => e.type); // => ['thing-submitted', 'fault']
```

## Packages

| Package | What it has |
| --- | --- |
| `@ryvulet/core` | events, rules, `assemble`/`handler`, `pipeline`, faults, common steps and filters, `fetchHttp`, claim-check, the `sendMessages` flavor |
| `@ryvulet/dynamodb` | `fromDynamodb`, connector, sinks, queries; flavors `materialize`, `update`, `cdc`, `collect`, `correlate`, `evaluate`, `expired`, `job` |
| `@ryvulet/eventbridge` | `fromEventBridge`, `fromCron`, `publishToEventBridge` |
| `@ryvulet/kinesis` | `fromKinesis`, `publishToKinesis` |
| `@ryvulet/sqs` | `fromSqsEvent`, `fromSqs`, `sendToSqs` |
| `@ryvulet/sns` | `fromSns`, `publishToSns` |
| `@ryvulet/s3` | `fromS3Event`, `fromS3`, `fromSqsSnsS3`, object sinks and queries, `materializeS3`, `s3ClaimCheck` |
| `@ryvulet/cognito` | `fromCognito`, `cognitoHandler` |
| `@ryvulet/firehose` | `fromFirehose`, `firehoseHandler`, `firehoseTransform`, `sendToFirehose` |
| `@ryvulet/lambda` | `invokeLambda`, event source mapping steps (`listEventSourceMappings`, `createEventSourceMapping`, `updateEventSourceMapping`, `deleteEventSourceMapping`) |
| `@ryvulet/cloudwatch` | `putMetrics` |
| `@ryvulet/scheduler` | `scheduleEvent` |
| `@ryvulet/timestream` | `writeRecords`, `materializeTimestream` |
| `@ryvulet/secrets-manager` | `getSecrets` |

## Coming from aws-lambda-stream

The concepts, names, fault events and environment variables are the same. The differences:

- Rules are flavor calls (`materialize({...})`) from a builder typed with your events
  (`dynamodb<Events>()`), not objects with a `flavor` field.
- Field names are fixed, not configurable (`xxxRequestField`, `eventField`): publishers
  always publish `uow.emit`.
- Rules fan out with strop's `fork`, which is backpressured: the source is read at the pace
  of the slowest rule.
- No module state: faults are collected per invocation, and query results are cached per
  invocation (upstream's cache never expired).
- Failures are an error class, `Fault`, rather than a property set on errors.
- Where an upstream field name meant two things, it is renamed after its request: Lambda's
  `createRequest`/`updateRequest`/`deleteRequest`/`listRequest` are
  `createEventSourceMappingRequest` and so on, and CloudWatch's `putRequest` is
  `putMetricDataRequest` (DynamoDB and S3 use the short names).
- Requests to another region get their own client instead of switching the region of a
  shared one.
- `fetch` is `fetchHttp`, so it doesn't hide the global `fetch`.
- Firehose transformations use `firehoseHandler`, which answers Firehose for every record,
  instead of a `firehoseDrop` rule.
- There is no STS connector: pass the SDK's `fromTemporaryCredentials` as `credentials` (see
  the guide).
