# event-hub example

The [aws-lambda-stream event-hub template](https://github.com/jgilbert01/templates/tree/master/template-event-hub),
for Serverless Framework v4: the subsystem's event hub. Services publish their domain events
to its bus as their state changes, and subscribe to the events they need from it, so each can
keep working when the others are down.

It has no functions, only resources:

- **Bus** (`serverless/bus.yml`): the EventBridge bus. Its stack outputs `busName` and
  `busArn` are how services find it: the [bff-service example](../bff-service) reads
  `${cf:template-event-hub-<stage>.busName}` and `.busArn`, publishes with
  `publishToEventBridge`, and subscribes its listener's queue with a rule on the bus.
- **Archive** (`serverless/archive.yml`): every domain event (faults excluded), kept for
  replay: to rebuild a service's views or backfill a new one.
- **Kinesis stream** (`serverless/kinesis.yml`, optional): a stream fed from the bus, for
  consumers that want ordered, batched delivery with `fromKinesis`. Outputs `stream1Arn`.
- **CloudWatch logs** (`serverless/cw.yml`, optional): every event, and every fault
  separately, logged for visibility.

Fault events go to the bus like any other event; a fault monitor service (the upstream
template-event-fault-monitor) can subscribe to `type: fault` to store and resubmit them.

## Deploying

Deploy it before the services that use it, with the Serverless Framework v4 CLI:

```sh
cd examples/event-hub
serverless deploy --stage dev --region us-west-2
```

Compared with the template, the cross-account and cross-region pieces (ingress, egress and
global buses) and the organization-specific deployment bucket, role and permissions
boundary are left out.
