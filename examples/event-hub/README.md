# event-hub example

The [aws-lambda-stream event-hub template](https://github.com/jgilbert01/templates/tree/master/template-event-hub),
for Serverless Framework v4, Terraform and AWS CDK: the subsystem's event hub. Services publish their domain events
to its bus as their state changes, and subscribe to the events they need from it, so each can
keep working when the others are down.

It has no functions, only resources:

- **Bus:** the EventBridge bus, named `<subsys>-event-hub-<stage>-bus`. Services find it by
  that name, so a hub deployed with one tool works with services deployed with another. The
  [bff-service example](../bff-service) publishes to it with `publishToEventBridge`, and
  subscribes its listener's queue with a rule on it.
- **Archive:** every domain event (faults excluded), kept for replay: to rebuild a service's
  views or backfill a new one.
- **Kinesis stream** (optional): a stream fed from the bus, for consumers that want
  ordered, batched delivery with `fromKinesis`.
- **CloudWatch logs** (optional): every event, and every fault separately, logged for
  visibility.

Fault events go to the bus like any other event; a fault monitor service (the upstream
template-event-fault-monitor) can subscribe to `type: fault` to store and resubmit them.

## Deploying

Deploy it before the services that use it, with any of the three tools.

**Serverless Framework v4:** `serverless.yml` and `serverless/`. Uncomment `kinesis.yml` or
`cw.yml` in `serverless.yml` for the optional parts.

```sh
cd examples/event-hub
serverless deploy --stage dev --region us-west-2
```

**Terraform:** `terraform/`. Set `enable_kinesis` or `enable_logs` for the optional parts.

```sh
cd examples/event-hub/terraform
terraform init
terraform apply -var stage=dev
```

**AWS CDK:** `cdk/`, its own npm project. Pass `-c kinesis=true` or `-c logs=true` for the
optional parts.

```sh
cd examples/event-hub/cdk
npm install
npx cdk deploy -c stage=dev
```

Compared with the template, the cross-account and cross-region pieces (ingress, egress and
global buses) and the organization-specific deployment bucket, role and permissions
boundary are left out.
