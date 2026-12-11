import { App } from 'aws-cdk-lib';
import { BffServiceStack } from './stack.ts';

const app = new App();
// cdk deploy -c stage=prd to change them.
const subsys: string = app.node.getContext('subsys');
const stage: string = app.node.getContext('stage');

new BffServiceStack(app, `${subsys}-bff-service-${stage}`, {
  subsys,
  stage,
  env: { account: process.env['CDK_DEFAULT_ACCOUNT'], region: process.env['CDK_DEFAULT_REGION'] },
  tags: { service: `${subsys}-bff-service`, env: stage },
});
