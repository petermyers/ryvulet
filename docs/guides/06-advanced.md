# Advanced

## Claim-check for large events

EventBridge takes events up to 256 KiB, Kinesis records up to 1 MiB. Give a publisher a claim
check and it stores larger events in S3, publishing a pointer instead (the envelope and an
`s3` location); give the consuming source the same claim check and it fetches them back.
Without one, an event too large to publish is a fault.

```ts
import { handler } from '@ryvulet/core';
import { publishToEventBridge } from '@ryvulet/eventbridge';
import { s3ClaimCheck } from '@ryvulet/s3';
import { fromSqsEvent, type SqsEvent } from '@ryvulet/sqs';

const claimCheck = s3ClaimCheck(); // bucket: env CLAIMCHECK_BUCKET_NAME

export const handle = handler(
  (event: SqsEvent) => fromSqsEvent(event, { claimCheck }),
  [/* rules that publish with publishToEventBridge({ claimCheck }) */],
  { publish: publishToEventBridge({ claimCheck }) },
);
```

Only the publishers and sources you pass it to use S3, so only those functions need
`@ryvulet/s3` and `@aws-sdk/client-s3`.

## Credentials for another account (STS)

Upstream has an STS connector for assuming a role in another account. The AWS SDK does this
itself: give a connector a credential provider through `additionalClientOpts`, and the SDK
assumes the role and refreshes the credentials before they expire.

```ts
import { fromTemporaryCredentials } from '@aws-sdk/credential-providers';
import { publishToEventBridge } from '@ryvulet/eventbridge';

// Create the provider once, outside the handler: connectors reuse a client per
// configuration, comparing a provider by identity.
const credentials = fromTemporaryCredentials({
  params: { RoleArn: 'arn:aws:iam::123456789012:role/publisher', RoleSessionName: 'ryvulet' },
});

const publishToPartner = publishToEventBridge({
  busName: 'partner-bus',
  additionalClientOpts: { credentials, region: 'us-east-1' },
});
```

`fromTemporaryCredentials` is in `@aws-sdk/credential-providers`.
