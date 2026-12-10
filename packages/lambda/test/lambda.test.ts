import { strop } from 'strop';
import {
  CreateEventSourceMappingCommand,
  DeleteEventSourceMappingCommand,
  InvokeCommand,
  LambdaClient,
  ListEventSourceMappingsCommand,
  UpdateEventSourceMappingCommand,
} from '@aws-sdk/client-lambda';
import { mockClient } from 'aws-sdk-client-mock';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { Fault, clearClients } from '@ryvulet/core';
import {
  createEventSourceMapping,
  deleteEventSourceMapping,
  invokeLambda,
  listEventSourceMappings,
  updateEventSourceMapping,
} from '../src/index.ts';

describe('lambda', () => {
  const lambda = mockClient(LambdaClient);
  beforeEach(() => {
    lambda.reset();
    clearClients();
    vi.stubEnv('AWS_REGION', 'us-west-2');
  });
  afterEach(() => vi.unstubAllEnvs());

  it('invokeLambda invokes with each invokeRequest, passing uows without one', async () => {
    lambda.on(InvokeCommand).resolves({ StatusCode: 200 });
    const out = await strop([{ invokeRequest: { FunctionName: 'f1', Payload: '{"a":1}' } }, {}])
      .through(invokeLambda())
      .toArray();
    expect(out).toEqual([
      { invokeRequest: { FunctionName: 'f1', Payload: '{"a":1}' }, invokeResponse: { StatusCode: 200 } },
      {},
    ]);
    expect(lambda.commandCalls(InvokeCommand)[0]?.args[0].input).toEqual({ FunctionName: 'f1', Payload: '{"a":1}' });
  });

  it('invokeLambda faults a failed invocation', async () => {
    lambda.on(InvokeCommand).rejects(new Error('down'));
    const errors: Error[] = [];
    await strop([{ invokeRequest: { FunctionName: 'f1' } }])
      .through(invokeLambda({ parallel: 1 }))
      .errors((e) => void errors.push(e))
      .toArray();
    expect(errors[0]).toBeInstanceOf(Fault);
    expect(errors[0]?.message).toBe('down');
  });

  it('manages event source mappings, each request in its own region', async () => {
    lambda.on(ListEventSourceMappingsCommand).resolves({ EventSourceMappings: [{ UUID: 'u1' }] });
    lambda.on(CreateEventSourceMappingCommand).resolves({ UUID: 'u2' });
    lambda.on(UpdateEventSourceMappingCommand).resolves({ UUID: 'u1', State: 'Disabling' });
    lambda.on(DeleteEventSourceMappingCommand).resolves({ UUID: 'u1' });
    const [uow] = await strop([
      {
        listEventSourceMappingsRequest: { region: 'us-east-1', FunctionName: 'f' },
        createEventSourceMappingRequest: { FunctionName: 'f', EventSourceArn: 'arn' },
        updateEventSourceMappingRequest: { region: 'eu-west-1', UUID: 'u1', Enabled: false },
        deleteEventSourceMappingRequest: { UUID: 'u1' },
      },
    ])
      .through(listEventSourceMappings())
      .through(createEventSourceMapping())
      .through(updateEventSourceMapping())
      .through(deleteEventSourceMapping())
      .toArray();
    expect(uow).toMatchObject({
      listEventSourceMappingsResponse: { EventSourceMappings: [{ UUID: 'u1' }] },
      createEventSourceMappingResponse: { UUID: 'u2' },
      updateEventSourceMappingResponse: { State: 'Disabling' },
      deleteEventSourceMappingResponse: { UUID: 'u1' },
    });
    const regions = await Promise.all(
      lambda.calls().map(async (call) => [(call.args[0] as { constructor: { name: string } }).constructor.name, await (call.thisValue as LambdaClient).config.region()]),
    );
    expect(regions).toEqual([
      ['ListEventSourceMappingsCommand', 'us-east-1'],
      ['CreateEventSourceMappingCommand', 'us-west-2'],
      ['UpdateEventSourceMappingCommand', 'eu-west-1'],
      ['DeleteEventSourceMappingCommand', 'us-west-2'],
    ]);
    expect(lambda.commandCalls(UpdateEventSourceMappingCommand)[0]?.args[0].input).toEqual({ UUID: 'u1', Enabled: false });
  });
});
