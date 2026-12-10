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
  update request for an event. Each is a zod schema, with its TypeScript type derived from
  it, so the types and the runtime checks can't drift apart.

Both functions validate what they receive. The listener checks the domain events from other
services by type (`schemas` in `src/listener/rules.ts`); the trigger checks the table's items
by entity (`fromDynamodb`'s `schemas`: one `ThingItem` schema for every `thing-*` change).
Data that doesn't match becomes a fault event, before any rule sees it.

Each function has its rules in `rules.ts` and its handler in `index.ts`. The handler module
sets the default publisher (`setDefaultPublish(publishToEventBridge())`), which publishes the
trigger's domain events and both functions' fault events.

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

## Deploying

`serverless.yml` and `serverless/` are the template's configuration, for Serverless
Framework v4 and TypeScript:

- v4's built-in esbuild build bundles each handler into one ES module for the `nodejs26.x`
  runtime (in public preview on Lambda as of this writing). The AWS SDK is left out of the
  bundle: the runtime provides it. `esbuild.config.js` adds what `serverless.yml` can't
  express; in this repo, that includes reading the `@ryvulet/*` packages from source
  (`conditions: ['source']`), which you drop when they come from npm.
- The listener's queue subscribes to `thing-*` events on the event hub's bus, which another
  stack owns (the template-event-hub template): `${subsys}-event-hub-${stage}`, with outputs
  `busName` and `busArn`.
- The entities table, with its stream for the trigger, is defined here.

With the Serverless Framework v4 CLI installed (`npm install -g serverless`, then log in or
set a license key):

```sh
cd examples/bff-service
serverless deploy --stage dev --region us-west-2
```

Compared with the template, the table is a single-region `AWS::DynamoDB::Table` rather than a
global table, and the deployment bucket, deployment role and permissions boundary (specific
to the template's organization) are left out: add them under `provider` if your
organization uses them.
