import { strop } from 'strop';
import { CloudWatchClient, PutMetricDataCommand } from '@aws-sdk/client-cloudwatch';
import { mockClient } from 'aws-sdk-client-mock';
import { beforeEach, describe, expect, it } from 'vitest';
import { Fault, clearClients } from '@ryvulet/core';
import { putMetrics } from '../src/index.ts';

describe('putMetrics', () => {
  const cw = mockClient(CloudWatchClient);
  beforeEach(() => {
    cw.reset();
    clearClients();
  });

  it('puts each putMetricDataRequest, passing uows without one', async () => {
    cw.on(PutMetricDataCommand).resolves({});
    const putMetricDataRequest = { Namespace: 'ns', MetricData: [{ MetricName: 'm', Value: 1 }] };
    const out = await strop([{ putMetricDataRequest }, {}]).through(putMetrics()).toArray();
    expect(out).toEqual([{ putMetricDataRequest, putMetricDataResponse: {} }, {}]);
    expect(cw.commandCalls(PutMetricDataCommand)[0]?.args[0].input).toEqual(putMetricDataRequest);
  });

  it('faults a failed request', async () => {
    cw.on(PutMetricDataCommand).rejects(new Error('down'));
    const errors: Error[] = [];
    await strop([{ putMetricDataRequest: { Namespace: 'ns', MetricData: [] } }])
      .through(putMetrics({ parallel: 1 }))
      .errors((e) => void errors.push(e))
      .toArray();
    expect(errors[0]).toBeInstanceOf(Fault);
  });
});
