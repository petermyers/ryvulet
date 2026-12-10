# Flavors

A flavor is a ready-made pipeline for a common job: you fill in the parts that are yours (which
events, what to write, what to publish) and the flavor does the rest. Each service package has
a builder that binds the flavors to your events map, so every callback gets `uow.event` typed
as the events the rule handles:

```ts
import { dynamodb } from '@ryvulet/dynamodb';

type Events = {
  'thing-submitted': { thing: { id: string; name: string } };
  'thing-deleted': { thing: { id: string } };
};
const { materialize, cdc } = dynamodb<Events>();
```

Every rule has an `id` (unique: it names the pipeline in logs and fault events), an
`eventType` (a type, a list of types, or a RegExp), and optionally `filters` (more
conditions on the typed uow) and `parallel`. Pass the rules to `handler` with a source.

The flavors that publish (`cdc`, `evaluate`, `expired`, `job`) take a `publish` option. Most
services publish everything to one bus, so set a default once instead, in the module that
defines the handlers; it also publishes fault events. The examples below pass `publish`
explicitly, which works either way.

```ts
import { setDefaultPublish } from '@ryvulet/core';
import { publishToEventBridge } from '@ryvulet/eventbridge';

setDefaultPublish(publishToEventBridge());
```

## materialize

Turn events into a materialized view: each event becomes a DynamoDB update. Use it in a
listener to save what other services publish. `timestampCondition` makes the update apply
only if the event is newer than what is stored, so redelivered and out-of-order events
don't overwrite newer data.

```ts
import { handler } from '@ryvulet/core';
import { dynamodb, timestampCondition, updateExpression } from '@ryvulet/dynamodb';
import { fromEventBridge, publishToEventBridge, type EventBridgeEvent } from '@ryvulet/eventbridge';

type Events = {
  'thing-submitted': { thing: { id: string; name: string } };
  'thing-deleted': { thing: { id: string } };
};
const { materialize } = dynamodb<Events>();

export const listener = handler(
  (event: EventBridgeEvent) => fromEventBridge(event),
  [
    materialize({
      id: 'm1',
      eventType: 'thing-submitted',
      toUpdateRequest: (uow) => ({
        Key: { pk: uow.event.thing.id, sk: 'thing' },
        ...updateExpression({ name: uow.event.thing.name, timestamp: uow.event.timestamp }),
        ...timestampCondition(),
      }),
    }),
    materialize({
      id: 'm2',
      eventType: 'thing-deleted',
      toUpdateRequest: (uow) => ({
        Key: { pk: uow.event.thing.id, sk: 'thing' },
        ...updateExpression({ deleted: true, timestamp: uow.event.timestamp }),
        ...timestampCondition(),
      }),
    }),
  ],
  { publish: publishToEventBridge() },
);
```

`materialize` also takes `compact` and `splitOn` (see [Steps](#guides-steps)), and
`toFallbackUpdateRequest`, applied when the update's condition fails.

## cdc

Change data capture: publish a domain event for each change to the service's table. It runs
in the trigger function, on the table's DynamoDB stream. `toEvent` builds the event to
publish; its `id`, `partitionKey`, `timestamp` and `tags` default to the change's.
`queryRelated` first queries the other items under the changed item's partition key (in
single-table designs, its children), in `uow.queryResponse`.

```ts
import { handler } from '@ryvulet/core';
import { dynamodb, fromDynamodb } from '@ryvulet/dynamodb';
import { publishToEventBridge } from '@ryvulet/eventbridge';

type ThingItem = { pk: string; sk: string; name: string; status?: 'APPROVED' };
type Events = {
  'thing-created': { raw: { new: ThingItem } };
  'thing-updated': { raw: { new: ThingItem; old: ThingItem } };
  'thing-submitted': { thing: { id: string; name: string; elements: number } };
  'thing-approved': { thing: { id: string; name: string; elements: number } };
};
const { cdc } = dynamodb<Events>();
const publish = publishToEventBridge();

export const trigger = handler(
  fromDynamodb,
  [
    cdc({
      id: 't1',
      eventType: ['thing-created', 'thing-updated'],
      queryRelated: true,
      publish,
      toEvent: (uow) => {
        const item = uow.event.raw.new;
        const thing = { id: item.pk, name: item.name, elements: (uow.queryResponse ?? []).length - 1 };
        return item.status === 'APPROVED' ? { type: 'thing-approved', thing } : { type: 'thing-submitted', thing };
      },
    }),
  ],
  { publish },
);
```

Changes to items written with `latched: true` are not published.

## update

React to an event by updating related items: query (`toQueryRequest`) and/or get
(`toGetRequest`) what the event affects, fan out with `splitOn`, then update each. For
example, when a thing is renamed, update every item that copies its name:

```ts
import { dynamodb, updateExpression } from '@ryvulet/dynamodb';

type Events = { 'thing-renamed': { thing: { id: string; name: string } } };
const { update } = dynamodb<Events>();

export const rule = update({
  id: 'u1',
  eventType: 'thing-renamed',
  toQueryRequest: (uow) => ({
    IndexName: 'ThingIndex',
    KeyConditionExpression: '#thing = :thing',
    ExpressionAttributeNames: { '#thing': 'thingId' },
    ExpressionAttributeValues: { ':thing': uow.event.thing.id },
  }),
  splitOn: (uow) => uow.queryResponse ?? [],
  toUpdateRequest: (uow) => ({
    Key: { pk: uow.split['pk'], sk: uow.split['sk'] },
    ...updateExpression({ thingName: uow.event.thing.name }),
  }),
});
```

`update` handles change events and events stored by `collect`. Changes to latched items
are skipped unless `skipLatched` is set.

## collect, correlate and evaluate

Together these implement event sourcing for complex event processing: `collect` stores
events in a micro event store (a DynamoDB table), `correlate` stores them again under a
key that relates them (a customer, an order), and `evaluate` looks at each event along
with the events correlated with it and emits higher-order events.

`collect` runs in a listener. Events are stored by id, so a redelivered event is stored
once. `correlationKey` indexes the event (default: its partitionKey) and `ttl` sets how many
days to keep it:

```ts
import { handler } from '@ryvulet/core';
import { dynamodb } from '@ryvulet/dynamodb';
import { fromEventBridge, publishToEventBridge, type EventBridgeEvent } from '@ryvulet/eventbridge';

type Events = {
  'order-placed': { order: { id: string; customerId: string; total: number } };
  'order-shipped': { order: { id: string; customerId: string } };
};
const { collect } = dynamodb<Events>();

export const listener = handler(
  (event: EventBridgeEvent) => fromEventBridge(event),
  [collect({ id: 'c1', eventType: /order-.*/, ttl: 30 })],
  { publish: publishToEventBridge() },
);
```

`correlate` and `evaluate` run in the event table's trigger, on its stream. Here, every
order is correlated by customer, and a customer's third order in the TTL window emits
`customer-loyal`:

```ts
import { handler } from '@ryvulet/core';
import { dynamodb, fromDynamodb } from '@ryvulet/dynamodb';
import { publishToEventBridge } from '@ryvulet/eventbridge';

type Order = { id: string; customerId: string; total: number };
type Events = {
  'order-placed': { order: Order };
  'customer-loyal': { customerId: string };
};
const { correlate, evaluate } = dynamodb<Events>();
const publish = publishToEventBridge();

export const trigger = handler(
  fromDynamodb,
  [
    correlate({
      id: 'cr1',
      eventType: 'order-placed',
      correlationKey: (uow) => uow.event.order.customerId,
    }),
    evaluate({
      id: 'ev1',
      eventType: 'order-placed',
      publish,
      expression: (uow) => uow.correlated.filter((e) => e.type === 'order-placed').length === 3,
      emit: (uow, template) => ({ ...template, type: 'customer-loyal', customerId: uow.event.order.customerId }),
    }),
  ],
  { publish },
);
```

Without `expression`, `evaluate` emits for every event: a simple way to turn one event
into another. `emit` can also be just an event type, which re-publishes the event's
payload under that type.

## expired

With `expire: true`, `collect` and `correlate` ask DynamoDB's TTL to tell you when an event
has expired: `expired` emits `<type>-expired` when the item is removed. Use it for
timeouts on event time (an order not shipped within its window), not for precise timers:
TTL deletion can take a while.

```ts
import { handler } from '@ryvulet/core';
import { dynamodb, expired, fromDynamodb } from '@ryvulet/dynamodb';
import { publishToEventBridge } from '@ryvulet/eventbridge';

type Events = { 'order-placed': { order: { id: string } } };
const { collect } = dynamodb<Events>();

// In the listener: keep orders for 7 days, then expire them.
export const collectOrders = collect({ id: 'c1', eventType: 'order-placed', ttl: 7, expire: true });

// In the event table's trigger: publish `order-placed-expired`.
export const trigger = handler(fromDynamodb, [expired({ publish: publishToEventBridge() })], {
  publish: publishToEventBridge(),
});
```

## job

A batch job started by an event, usually an item inserted into the table: scan
(`toScanRequest`) or query (`toQuerySplitRequest`) for the items to process, then for each
update the table and/or publish an event. Here, inserting a `job` item reminds every
approved thing:

```ts
import { dynamodb } from '@ryvulet/dynamodb';
import { publishToEventBridge } from '@ryvulet/eventbridge';

type Events = {
  'job-created': { raw: { new: { pk: string; sk: string } } };
  'thing-reminded': { thing: { id: string } };
};
const { job } = dynamodb<Events>();

export const rule = job({
  id: 'j1',
  eventType: 'job-created',
  publish: publishToEventBridge(),
  toScanRequest: () => ({
    FilterExpression: '#status = :status',
    ExpressionAttributeNames: { '#status': 'status' },
    ExpressionAttributeValues: { ':status': 'APPROVED' },
  }),
  toEvent: (uow) => {
    const id = String(uow.scanResponse?.Item['pk']);
    return { id: `${uow.event.id}.${id}`, type: 'thing-reminded', timestamp: uow.event.timestamp, thing: { id } };
  },
});
```

`toCursorUpdateRequest` records progress on the job item once, with the last item
processed.

## sendMessages

Send a message for each event: a notification, or a command to another system's queue. The
sender decides the message type: `sendToSqs()` takes SQS entries, `publishToSns()` SNS
entries.

```ts
import { sendMessages } from '@ryvulet/core';
import { sendToSqs } from '@ryvulet/sqs';

type Events = { 'thing-approved': { thing: { id: string; ownerEmail: string } } };

export const rule = sendMessages<Events>()({
  id: 's1',
  eventType: 'thing-approved',
  send: sendToSqs({ queueUrl: 'https://sqs.us-west-2.amazonaws.com/123456789012/emails' }),
  toMessage: (uow) => ({
    Id: uow.event.id,
    MessageBody: JSON.stringify({ to: uow.event.thing.ownerEmail, template: 'approved' }),
  }),
});
```

## materializeS3

A materialized view in S3: write (`toPutRequest`) or delete (`toDeleteRequest`) an object
per event, e.g. to build a data lake or publish static content. `toGetRequest` reads an
object first, available to both as `uow.getResponse`.

```ts
import { s3 } from '@ryvulet/s3';

type Events = {
  'thing-approved': { thing: { id: string; name: string } };
  'thing-deleted': { thing: { id: string } };
};
const { materializeS3 } = s3<Events>();

export const rules = [
  materializeS3({
    id: 's3a',
    eventType: 'thing-approved',
    toPutRequest: (uow) => ({
      Key: `things/${uow.event.thing.id}.json`,
      Body: JSON.stringify(uow.event.thing),
      ContentType: 'application/json',
    }),
  }),
  materializeS3({
    id: 's3d',
    eventType: 'thing-deleted',
    toDeleteRequest: (uow) => ({ Key: `things/${uow.event.thing.id}.json` }),
  }),
];
```

The bucket defaults to env `BUCKET_NAME`.

## materializeTimestream

A time series in Timestream: write records for each event, for metrics and dashboards.

```ts
import { timestream } from '@ryvulet/timestream';

type Events = { 'order-placed': { order: { id: string; region: string; total: number } } };
const { materializeTimestream } = timestream<Events>();

export const rule = materializeTimestream({
  id: 'ts1',
  eventType: 'order-placed',
  toWriteRequest: (uow) => ({
    DatabaseName: 'sales',
    TableName: 'orders',
    Records: [
      {
        Dimensions: [{ Name: 'region', Value: uow.event.order.region }],
        MeasureName: 'total',
        MeasureValue: String(uow.event.order.total),
        MeasureValueType: 'DOUBLE',
        Time: String(uow.event.timestamp),
      },
    ],
  }),
});
```

## firehoseTransform

Transform the records of a Firehose delivery stream, e.g. to flatten events into rows for a
data lake. Use it with `firehoseHandler`, which answers Firehose for every record: the
transformed ones `Ok`, the rest `Dropped`. The default metadata partitions the output by
`table` and the event's date and time, for dynamic partitioning.

```ts
import { firehose, firehoseHandler } from '@ryvulet/firehose';

type Events = { 'order-placed': { order: { id: string; total: number } } };
const { firehoseTransform } = firehose<Events>();

export const handle = firehoseHandler([
  firehoseTransform({
    id: 'f1',
    eventType: 'order-placed',
    tableName: 'orders',
    transform: (uow) => ({ id: uow.event.order.id, total: uow.event.order.total, at: uow.event.timestamp }),
  }),
]);
```

To write your own pipeline instead of a flavor, see
[Custom pipelines](#guide-custom-pipelines).
