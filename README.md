# ryvulet

Typed event stream processing for AWS Lambda: a TypeScript port of
[aws-lambda-stream](https://github.com/jgilbert01/aws-lambda-stream), built on
[strop](https://github.com/petermyers/strop). Declare your service's events once, and every
rule, flavor and step is typed against them.

**[Documentation](https://petermyers.github.io/ryvulet/)** · [Example service](examples/bff-service) · [Example event hub](examples/event-hub)

```ts
import { handler } from '@ryvulet/core';
import { dynamodb, updateExpression } from '@ryvulet/dynamodb';
import { publishToEventBridge } from '@ryvulet/eventbridge';
import { fromSqsEvent } from '@ryvulet/sqs';

type Events = {
  'thing-submitted': { thing: { id: string; name: string } };
};
const { materialize } = dynamodb<Events>();

export const handle = handler(fromSqsEvent, [
  materialize({
    id: 'm1',
    eventType: 'thing-submitted', // uow.event is a typed thing-submitted event
    toUpdateRequest: (uow) => ({
      Key: { pk: uow.event.thing.id, sk: 'thing' },
      ...updateExpression({ name: uow.event.thing.name }),
    }),
  }),
], { publish: publishToEventBridge() });
```

Requires Node 26+. The service packages take the AWS SDK v3 clients they use as peer
dependencies.

| Package | |
| --- | --- |
| [`@ryvulet/core`](packages/core) | events, rules, `assemble`/`handler`, `pipeline`, faults, steps and filters, `fetchHttp`, claim-check, `sendMessages` |
| [`@ryvulet/dynamodb`](packages/dynamodb) | `fromDynamodb`, connector, sinks, queries; `materialize`, `update`, `cdc`, `collect`, `correlate`, `evaluate`, `expired`, `job` |
| [`@ryvulet/eventbridge`](packages/eventbridge) | `fromEventBridge`, `fromCron`, `publishToEventBridge` |
| [`@ryvulet/kinesis`](packages/kinesis) | `fromKinesis`, `publishToKinesis` |
| [`@ryvulet/sqs`](packages/sqs) | `fromSqsEvent`, `fromSqs`, `sendToSqs` |
| [`@ryvulet/sns`](packages/sns) | `fromSns`, `publishToSns` |
| [`@ryvulet/s3`](packages/s3) | `fromS3Event`, `fromS3`, `fromSqsSnsS3`, object sinks and queries, `materializeS3`, `s3ClaimCheck` |
| [`@ryvulet/cognito`](packages/cognito) | `fromCognito`, `cognitoHandler` |
| [`@ryvulet/firehose`](packages/firehose) | `fromFirehose`, `firehoseHandler`, `firehoseTransform`, `sendToFirehose` |
| [`@ryvulet/lambda`](packages/lambda) | `invokeLambda`, event source mapping steps (`listEventSourceMappings`, `createEventSourceMapping`, `updateEventSourceMapping`, `deleteEventSourceMapping`) |
| [`@ryvulet/cloudwatch`](packages/cloudwatch) | `putMetrics` |
| [`@ryvulet/scheduler`](packages/scheduler) | `scheduleEvent` |
| [`@ryvulet/timestream`](packages/timestream) | `writeRecords`, `materializeTimestream` |
| [`@ryvulet/secrets-manager`](packages/secrets-manager) | `getSecrets` |

## Development

npm workspaces; every package is versioned together.

```sh
npm test            # vitest, all packages and the example
npm run coverage    # tests with coverage of packages/*/src
npm run typecheck
npm run build       # each package's dist/
npm run docs        # site/index.html; typechecks and runs the doc examples
```
