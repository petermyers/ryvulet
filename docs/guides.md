Recipes for common jobs. Each is a complete, typechecked example.

## Testing a rule

Run a rule over test events with `assemble`, mocking AWS with
[aws-sdk-client-mock](https://github.com/m-radzikowski/aws-sdk-client-mock). The sources
have test helpers that build Lambda events (`toDynamodbRecords`, `toKinesisRecords`,
`toSqsEventRecords`, `toEventBridgeRecord`).

```ts
import { assemble } from '@ryvulet/core';
import { dynamodb, fromDynamodb, toDynamodbRecords, updateExpression } from '@ryvulet/dynamodb';
import { DynamoDBDocumentClient, UpdateCommand } from '@aws-sdk/lib-dynamodb';
import { mockClient } from 'aws-sdk-client-mock';

type Events = { 'thing-created': { raw: { new: { pk: string; name: string } } } };
const { materialize } = dynamodb<Events>();

const ddb = mockClient(DynamoDBDocumentClient);
ddb.on(UpdateCommand).resolves({});

const rule = materialize({
  id: 'm1',
  eventType: 'thing-created',
  tableName: 'views',
  toUpdateRequest: (uow) => ({ Key: { pk: uow.event.raw.new.pk }, ...updateExpression({ name: uow.event.raw.new.name }) }),
});
const events = toDynamodbRecords([{ timestamp: 1, keys: { pk: '1', sk: 'thing' }, newImage: { pk: '1', sk: 'thing', discriminator: 'thing', name: 'One', timestamp: 1 } }]);
process.env['AWS_REGION'] = 'us-west-2';

await assemble(fromDynamodb(events), [rule]).done();
ddb.commandCalls(UpdateCommand).map((c) => c.args[0].input.Key); // => [{ pk: '1' }]
```

## A complete service

[`examples/bff-service`](https://github.com/petermyers/ryvulet/tree/main/examples/bff-service)
is the aws-lambda-stream bff template, ported: a listener that saves the things from domain
events with `materialize`, and a trigger that publishes domain events for changes with `cdc`
and runs a `job`, each with tests. It also shows one events map per function: the listener's
`thing-created` is another service's domain event, the trigger's is a change to its own table.

## Configuration from the environment

Defaults come from the same environment variables as aws-lambda-stream: `ENTITY_TABLE_NAME`
and `EVENT_TABLE_NAME`, `BUS_NAME`, `BUS_SRC`, `STREAM_NAME`, `QUEUE_URL`, `TOPIC_ARN`,
`PARALLEL` and the per-step `*_PARALLEL`, `BATCH_SIZE`, `MAX_REQ_SIZE`, `TIMEOUT`, `TTL`,
`ENABLED_PIPELINES` / `DISABLED_PIPELINES` and `STREAM_RETRY_ENABLED`. An option given in
code wins. Resource names are read at each request, so tests can set them in `beforeEach`,
after the rules were built at import.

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

## Claim-check for large events

EventBridge takes events up to 256 KiB, Kinesis records up to 1 MiB. Give a publisher a claim
check and it stores larger events in S3, publishing a pointer instead (the envelope and an
`s3` location); give the consuming source the same claim check and it fetches them back.
Without one, an event too large to publish is a fault.

```ts
import { handler } from '@ryvulet/core';
import { publishToEventBridge } from '@ryvulet/eventbridge';
import { s3ClaimCheck } from '@ryvulet/s3';
import { fromSqsEvent, type SqsEvent } from '@ryvulet/sqs';

const claimCheck = s3ClaimCheck(); // bucket: env CLAIMCHECK_BUCKET_NAME

export const handle = handler(
  (event: SqsEvent) => fromSqsEvent(event, { claimCheck }),
  [/* rules that publish with publishToEventBridge({ claimCheck }) */],
  { publish: publishToEventBridge({ claimCheck }) },
);
```

Only the publishers and sources you pass it to use S3, so only those functions need
`@ryvulet/s3` and `@aws-sdk/client-s3`.

## Credentials for another account (STS)

Upstream has an STS connector for assuming a role in another account. The AWS SDK does this
itself: give a connector a credential provider through `additionalClientOpts`, and the SDK
assumes the role and refreshes the credentials before they expire.

```ts
import { fromTemporaryCredentials } from '@aws-sdk/credential-providers';
import { publishToEventBridge } from '@ryvulet/eventbridge';

// Create the provider once, outside the handler: connectors reuse a client per
// configuration, comparing a provider by identity.
const credentials = fromTemporaryCredentials({
  params: { RoleArn: 'arn:aws:iam::123456789012:role/publisher', RoleSessionName: 'ryvulet' },
});

const publishToPartner = publishToEventBridge({
  busName: 'partner-bus',
  additionalClientOpts: { credentials, region: 'us-east-1' },
});
```

`fromTemporaryCredentials` is in `@aws-sdk/credential-providers`.
