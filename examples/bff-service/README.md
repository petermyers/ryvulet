# bff-service example

The [aws-lambda-stream bff template](https://github.com/jgilbert01/templates/tree/master/template-bff-service),
ported to ryvulet: a backend-for-frontend service that keeps its own copy of the data its
frontend needs.

- **Listener** (`src/listener`): consumes `thing-*` domain events from the bus (through an
  SQS queue) and saves the things in the service's table with `materialize`. Its changes
  are `latched`.
- **Trigger** (`src/trigger`): reacts to changes in the table (its DynamoDB stream). `cdc`
  publishes a domain event for each change a command made (not the listener's latched ones),
  with the thing's elements queried from the same partition. A `job` publishes a reminder
  per approved thing.
- **Model** (`src/models/thing.ts`): the table's items, the thing they make up, and the
  update request for an event.

The template's REST API (lambda-api routes over the same model) isn't included: it doesn't
use the stream library.

## Typed events, per function

Each function declares the events it sees and emits. The listener's `thing-created` is a
domain event from another service, carrying a `thing`; the trigger's `thing-created` is a
change to its own table, carrying the item's images in `raw`. One map per function keeps
both typed.

The trigger also publishes `thing-deleted` for a deleted thing: the same type as the change
it reacts to, so that event's type allows either payload. The type checker flagged this when
the template was ported.

## Tests

`test/` drives each handler with Lambda events built by the sources' test helpers, with
the AWS SDK mocked by `aws-sdk-client-mock`:

```sh
npx vitest run examples/bff-service
```
