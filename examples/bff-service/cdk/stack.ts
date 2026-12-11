import { existsSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { Duration, RemovalPolicy, Stack, type StackProps } from 'aws-cdk-lib';
import { AttributeType, BillingMode, StreamViewType, Table, TableEncryption } from 'aws-cdk-lib/aws-dynamodb';
import { EventBus, Rule, RuleTargetInput } from 'aws-cdk-lib/aws-events';
import { SqsQueue } from 'aws-cdk-lib/aws-events-targets';
import { Architecture, Runtime, RuntimeFamily, StartingPosition } from 'aws-cdk-lib/aws-lambda';
import { DynamoEventSource, SqsEventSource } from 'aws-cdk-lib/aws-lambda-event-sources';
import { NodejsFunction, OutputFormat } from 'aws-cdk-lib/aws-lambda-nodejs';
import { LogGroup, RetentionDays } from 'aws-cdk-lib/aws-logs';
import { Queue } from 'aws-cdk-lib/aws-sqs';
import type { Construct } from 'constructs';

export interface BffServiceProps extends StackProps {
  subsys: string;
  stage: string;
}

/** The service's directory, where its src/ is. */
const service = fileURLToPath(new URL('..', import.meta.url));

/** The lockfile of the npm project the service's code belongs to: this repo, or the service once copied out. */
function lockfile(dir: string): string {
  const lock = join(dir, 'package-lock.json');
  if (existsSync(lock)) return lock;
  if (dirname(dir) === dir) throw new Error(`No package-lock.json above ${service}`);
  return lockfile(dirname(dir));
}
const depsLockFilePath = lockfile(service);

export class BffServiceStack extends Stack {
  constructor(scope: Construct, id: string, props: BffServiceProps) {
    super(scope, id, props);
    const prefix = `${props.subsys}-bff-service-${props.stage}`;

    // The event hub's bus (examples/event-hub), found by name, whichever tool deployed it.
    const bus = EventBus.fromEventBusName(this, 'Bus', `${props.subsys}-event-hub-${props.stage}-bus`);

    const table = new Table(this, 'EntitiesTable', {
      tableName: `${prefix}-entities`,
      partitionKey: { name: 'pk', type: AttributeType.STRING },
      sortKey: { name: 'sk', type: AttributeType.STRING },
      billingMode: BillingMode.PAY_PER_REQUEST,
      stream: StreamViewType.NEW_AND_OLD_IMAGES, // the trigger reads the changes
      timeToLiveAttribute: 'ttl',
      encryption: TableEncryption.AWS_MANAGED,
      removalPolicy: props.stage === 'prd' ? RemovalPolicy.RETAIN : RemovalPolicy.DESTROY,
    });
    table.addGlobalSecondaryIndex({
      indexName: 'gsi1',
      partitionKey: { name: 'discriminator', type: AttributeType.STRING },
      sortKey: { name: 'pk', type: AttributeType.STRING },
    });

    // The bus delivers thing-* events to the listener through this queue.
    const queue = new Queue(this, 'ListenerQueue', {
      queueName: `${prefix}-listener`,
      visibilityTimeout: Duration.seconds(180), // at least 6x the function timeout
    });
    new Rule(this, 'ListenerRule', {
      eventBus: bus,
      eventPattern: { detail: { type: [{ prefix: 'thing-' }] } },
      // The queue gets the domain event itself, which fromSqsEvent parses.
      targets: [new SqsQueue(queue, { message: RuleTargetInput.fromEventPath('$.detail') })],
    });

    const fn = (name: 'listener' | 'trigger') =>
      new NodejsFunction(this, name === 'listener' ? 'Listener' : 'Trigger', {
        functionName: `${prefix}-${name}`,
        entry: `${service}src/${name}/index.ts`,
        projectRoot: dirname(depsLockFilePath),
        depsLockFilePath,
        handler: 'handle',
        runtime: new Runtime('nodejs26.x', RuntimeFamily.NODEJS),
        architecture: Architecture.ARM_64,
        memorySize: 1024,
        timeout: Duration.seconds(30),
        logGroup: new LogGroup(this, `${name}-logs`, {
          logGroupName: `/aws/lambda/${prefix}-${name}`,
          retention: props.stage === 'prd' ? RetentionDays.ONE_MONTH : RetentionDays.THREE_DAYS,
          removalPolicy: RemovalPolicy.DESTROY,
        }),
        environment: {
          PROJECT: `${props.subsys}-bff-service`,
          STAGE: props.stage,
          NODE_OPTIONS: '--enable-source-maps',
          ENTITY_TABLE_NAME: table.tableName,
          BUS_NAME: bus.eventBusName,
          BUS_ARN: bus.eventBusArn,
        },
        bundling: {
          format: OutputFormat.ESM,
          target: 'node26',
          sourceMap: true,
          externalModules: ['@aws-sdk/*'], // the runtime provides the AWS SDK
          // Resolve @ryvulet/* to their TypeScript source in this repo; drop this when they come from npm.
          esbuildArgs: { '--conditions': 'source' },
          // Some dependencies still require() Node built-ins, which an ES module bundle lacks.
          banner: "import { createRequire } from 'node:module'; const require = createRequire(import.meta.url);",
        },
      });

    const listener = fn('listener');
    listener.addEventSource(new SqsEventSource(queue, { batchSize: 10 }));
    table.grantReadWriteData(listener);
    bus.grantPutEventsTo(listener); // fault events

    const trigger = fn('trigger');
    trigger.addEventSource(new DynamoEventSource(table, { startingPosition: StartingPosition.TRIM_HORIZON, batchSize: 100 }));
    table.grantReadData(trigger); // cdc's queryRelated, the job's scan
    bus.grantPutEventsTo(trigger); // domain events and fault events
  }
}
