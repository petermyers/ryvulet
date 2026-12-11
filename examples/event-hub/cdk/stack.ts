import { CfnOutput, Duration, RemovalPolicy, Stack, type StackProps } from 'aws-cdk-lib';
import { EventBus, Match, Rule, RuleTargetInput } from 'aws-cdk-lib/aws-events';
import { CloudWatchLogGroup, KinesisStream } from 'aws-cdk-lib/aws-events-targets';
import { Stream, StreamEncryption } from 'aws-cdk-lib/aws-kinesis';
import { LogGroup, RetentionDays } from 'aws-cdk-lib/aws-logs';
import type { Construct } from 'constructs';

export interface EventHubProps extends StackProps {
  subsys: string;
  stage: string;
  archiveRetentionDays: number;
  /** Add a Kinesis stream fed from the bus. */
  kinesis: boolean;
  /** Log every event, and every fault separately, to CloudWatch Logs. */
  logs: boolean;
}

/** The subsystem's event hub: the bus every service publishes to and subscribes from. */
export class EventHubStack extends Stack {
  constructor(scope: Construct, id: string, props: EventHubProps) {
    super(scope, id, props);
    const prefix = `${props.subsys}-event-hub-${props.stage}`;
    const notFaults = { type: Match.anythingBut('fault') };

    // The bus. Services find it by name: <subsys>-event-hub-<stage>-bus.
    const bus = new EventBus(this, 'Bus', { eventBusName: `${prefix}-bus` });
    new CfnOutput(this, 'busName', { value: bus.eventBusName });
    new CfnOutput(this, 'busArn', { value: bus.eventBusArn });

    // Every domain event (not faults), kept for replay: to rebuild a service's materialized
    // views, or to backfill a new service.
    bus.archive('Archive', {
      archiveName: `${prefix}-archive`,
      retention: Duration.days(props.archiveRetentionDays),
      eventPattern: { detail: notFaults },
    });

    if (props.kinesis) {
      // A Kinesis stream fed from the bus, for consumers that want ordered, batched,
      // replayable delivery (fromKinesis). Domain events from inside the subsystem only.
      const stream = new Stream(this, 'Stream1', {
        streamName: `${prefix}-s1`,
        shardCount: 1,
        retentionPeriod: Duration.hours(24),
        encryption: StreamEncryption.MANAGED,
      });
      new Rule(this, 'Stream1Rule', {
        eventBus: bus,
        eventPattern: { source: Match.anythingBut('external'), detail: notFaults },
        targets: [
          new KinesisStream(stream, {
            partitionKeyPath: '$.detail.partitionKey',
            // The record is the domain event itself, which fromKinesis parses.
            message: RuleTargetInput.fromEventPath('$.detail'),
          }),
        ],
      });
      new CfnOutput(this, 'stream1Arn', { value: stream.streamArn });
    }

    if (props.logs) {
      // Every event, and every fault separately, to see what flows through the hub.
      const log = (name: string, detail: Record<string, unknown>) =>
        new Rule(this, `Log-${name}`, {
          eventBus: bus,
          eventPattern: { detail },
          targets: [
            new CloudWatchLogGroup(
              new LogGroup(this, `${name}-logs`, {
                logGroupName: `/aws/events/${prefix}-${name}`,
                retention: RetentionDays.ONE_MONTH,
                removalPolicy: RemovalPolicy.DESTROY,
              }),
            ),
          ],
        });
      log('events', notFaults);
      log('faults', { type: ['fault'] });
    }
  }
}
