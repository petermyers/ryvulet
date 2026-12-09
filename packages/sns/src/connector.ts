import { PublishCommand, SNSClient, type PublishCommandOutput, type PublishInput } from '@aws-sdk/client-sns';
import { cachedClient, clientConfig, type ClientOptions } from '@ryvulet/core';

/** Options for {@link SnsConnector}. */
export interface SnsConnectorOptions extends ClientOptions {
  /** Default: env `TOPIC_ARN`. */
  topicArn?: string;
}

/** An SNS publish request; `TopicArn` defaults to the connector's topic. */
export type PublishRequest = PublishInput;

/** An SNS client for one topic. */
export class SnsConnector {
  readonly topicArn: string | undefined;
  readonly #client: SNSClient;

  constructor(options: SnsConnectorOptions = {}) {
    this.topicArn = options.topicArn ?? process.env['TOPIC_ARN'];
    const config = clientConfig('sns', options);
    this.#client = cachedClient('sns', config, () => new SNSClient(config));
  }

  publish(request: PublishRequest): Promise<PublishCommandOutput> {
    return this.#client.send(new PublishCommand({ TopicArn: this.topicArn, ...request }));
  }
}
