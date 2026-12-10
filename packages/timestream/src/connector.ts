import {
  TimestreamWriteClient,
  WriteRecordsCommand,
  type WriteRecordsCommandInput,
  type WriteRecordsCommandOutput,
} from '@aws-sdk/client-timestream-write';
import { cachedClient, clientConfig, type ClientOptions } from '@ryvulet/core';

/** Records to write to a table. */
export type WriteRequest = WriteRecordsCommandInput;

/** A Timestream client. Its timeout defaults to env `TIMESTREAM_TIMEOUT`, `TIMEOUT`, else 1000 ms. */
export class TimestreamConnector {
  readonly #client: TimestreamWriteClient;

  constructor(options: ClientOptions = {}) {
    const config = clientConfig('timestream', options);
    this.#client = cachedClient('timestream', config, () => new TimestreamWriteClient(config));
  }

  /** Write records. */
  writeRecords(request: WriteRequest): Promise<WriteRecordsCommandOutput> {
    return this.#client.send(new WriteRecordsCommand(request));
  }
}
