import { App } from 'aws-cdk-lib';
import { EventHubStack } from './stack.ts';

const app = new App();
// cdk deploy -c stage=prd -c kinesis=true to change them.
const context = (key: string): string => String(app.node.getContext(key));
const subsys = context('subsys');
const stage = context('stage');

new EventHubStack(app, `${subsys}-event-hub-${stage}`, {
  subsys,
  stage,
  archiveRetentionDays: Number(context('archiveRetentionDays')),
  kinesis: context('kinesis') === 'true',
  logs: context('logs') === 'true',
  env: { account: process.env['CDK_DEFAULT_ACCOUNT'], region: process.env['CDK_DEFAULT_REGION'] },
  tags: { service: `${subsys}-event-hub`, env: stage },
});
