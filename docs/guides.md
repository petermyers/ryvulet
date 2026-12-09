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
