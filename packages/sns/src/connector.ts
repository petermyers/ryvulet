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
  readonly #topicArn: string | undefined;
  readonly #client: SNSClient;

  constructor(options: SnsConnectorOptions = {}) {
    this.#topicArn = options.topicArn;
    const config = clientConfig('sns', options);
    this.#client = cachedClient('sns', config, () => new SNSClient(config));
  }

  /** The default topic (default: env `TOPIC_ARN`, read at each request). */
  get topicArn(): string | undefined {
    return this.#topicArn ?? process.env['TOPIC_ARN'];
  }

  publish(request: PublishRequest): Promise<PublishCommandOutput> {
    return this.#client.send(new PublishCommand({ TopicArn: this.topicArn, ...request }));
  }
}
