# Steps

The flavors share a set of steps for shaping what flows through a rule: which events it
takes, how many at a time, and in what shape. They are options on the flavors, and
functions you can use in your own pipelines.

## Filtering

`eventType` is the first filter: a type, a list of types or a RegExp. `filters` add
conditions on the typed uow; all must hold.

```ts
import { dynamodb, updateExpression } from '@ryvulet/dynamodb';

type Events = { 'order-placed': { order: { id: string; total: number; country: string } } };
const { materialize } = dynamodb<Events>();

export const bigOrders = materialize({
  id: 'big-orders',
  eventType: 'order-placed',
  filters: [(uow) => uow.event.order.total >= 1000, (uow) => uow.event.order.country === 'US'],
  toUpdateRequest: (uow) => ({ Key: { pk: uow.event.order.id, sk: 'big-order' }, ...updateExpression({ total: uow.event.order.total }) }),
});
```

Some events are dropped before any rule sees them: sources drop events tagged `skip` (what
integration tests publish, see `skipTag`), and the flavors that react to table changes
(`cdc`, `update`, `sendMessages`) skip changes to items written with `latched: true`.
`outSourceIsSelf` is a filter for events the service published itself.

## Compacting

A batch often holds several events for the same thing: a burst of updates to one order.
`compact: true` keeps only the latest event per partition key in the batch, so a rule
writes or publishes once per thing instead of once per event. The kept uow carries the
whole group, oldest first, as `uow.batch`.

```ts
import { strop } from 'strop';
import { commonSteps, type Uow } from '@ryvulet/core';

const uows: Uow[] = [
  { pipeline: 'p', record: {}, event: { id: '1', type: 'order-updated', partitionKey: 'o1', timestamp: 1 } },
  { pipeline: 'p', record: {}, event: { id: '2', type: 'order-updated', partitionKey: 'o2', timestamp: 2 } },
  { pipeline: 'p', record: {}, event: { id: '3', type: 'order-updated', partitionKey: 'o1', timestamp: 3 } },
];
const latest = await commonSteps(strop(uows), { compact: true }).toArray();
latest.map((uow) => uow.event.id); // => ['3', '2']
```

In a rule's callbacks, `uow.batch` is typed like the uow, so a rule can use the whole
group: here, one event per order with how many updates it had in the batch.

```ts
import { dynamodb } from '@ryvulet/dynamodb';
import { publishToEventBridge } from '@ryvulet/eventbridge';

type OrderItem = { pk: string; sk: string; status: string };
type Events = {
  'order-updated': { raw: { new: OrderItem; old: OrderItem } };
  'order-changed': { order: { id: string; status: string; updates: number } };
};
const { cdc } = dynamodb<Events>();

export const rule = cdc({
  id: 'orders',
  eventType: 'order-updated',
  compact: true,
  publish: publishToEventBridge(),
  toEvent: (uow) => ({
    type: 'order-changed',
    order: { id: uow.event.raw.new.pk, status: uow.event.raw.new.status, updates: uow.batch?.length ?? 1 },
  }),
});
```

`compact: { group, sort }` groups by something else, or orders by something other than
the event timestamp.

## Splitting

`splitOn` fans a uow out into one per element of a list: an order into its line items, a
query result into its items. Each new uow has the element as `uow.split`, with
`splitOnItemNumber` and `splitOnTotal`.

```ts
import { strop } from 'strop';
import { commonSteps, type EventEnvelope, type Uow } from '@ryvulet/core';

type OrderPlaced = EventEnvelope<'order-placed'> & { order: { items: string[] } };
const uows: Array<Uow<OrderPlaced>> = [
  { pipeline: 'p', record: {}, event: { id: '1', type: 'order-placed', timestamp: 1, order: { items: ['pen', 'ink'] } } },
];
const lines = await commonSteps(strop(uows), { splitOn: (uow) => uow.event.order.items }).toArray();
lines.map((uow) => `${uow.splitOnItemNumber}/${uow.splitOnTotal} ${uow.split}`); // => ['1/2 pen', '2/2 ink']
```

`update` and `job` split after their query, so `splitOn` can fan out over what was found.
`job` also splits its scan (`toScanRequest`) or query (`toQuerySplitRequest`), page by
page, into a uow per item.

## Batching and unbatching

The sinks batch for you: publishers, `sendToSqs` and `sendToFirehose` group uows into
requests by count (`batchSize`) and size, then hand each uow back with the response. In
your own pipelines, batch with strop's `batch`, send each batch as one request, and
unbatch with `flatMap`. Wrapping the request in `faulty({ batch }, ...)` makes a failure a
fault for the whole batch:

```ts
import { strop } from 'strop';
import { faulty } from '@ryvulet/core';

const uows = [{ record: { id: 1 } }, { record: { id: 2 } }, { record: { id: 3 } }];
const requests: number[][] = [];
const sendAll = async (ids: number[]) => {
  requests.push(ids);
  return { accepted: ids.length };
};

const sent = await strop(uows)
  .batch(2)
  .map((batch) =>
    faulty({ batch }, async () => {
      const response = await sendAll(batch.map((uow) => uow.record.id));
      return batch.map((uow) => ({ ...uow, response }));
    }),
  )
  .parallel(2)
  .flatMap((batch) => batch)
  .toArray();
requests; // => [[1, 2], [3]]
sent.map((uow) => uow.response.accepted); // => [2, 2, 1]
```

When requests have a size limit too, `batchWithSize` batches by count and bytes, and
faults a uow too large to send on its own.

## Parallelism and rate limits

Each step works on several uows at once, keeping their order. `parallel` on a rule sets
how many (default: env `PARALLEL`, else 4); the sinks have their own defaults and env
variables (`PUBLISH_PARALLEL`, `S3_PARALLEL`, ...). The sinks also take `rate:
{ num, ms }`, at most `num` requests per `ms` milliseconds, for APIs with low limits.

```ts
import { s3 } from '@ryvulet/s3';

type Events = { 'report-ready': { report: { id: string; csv: string } } };
const { materializeS3 } = s3<Events>();

export const rule = materializeS3({
  id: 'reports',
  eventType: 'report-ready',
  parallel: 8,
  rate: { num: 50, ms: 1000 },
  toPutRequest: (uow) => ({ Key: `reports/${uow.event.report.id}.csv`, Body: uow.event.report.csv }),
});
```
