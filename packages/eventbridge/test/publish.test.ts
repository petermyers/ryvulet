import { strop } from 'strop';
import { EventBridgeClient, PutEventsCommand } from '@aws-sdk/client-eventbridge';
import { mockClient } from 'aws-sdk-client-mock';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { Fault, clearClients, decompress, type EventEnvelope } from '@ryvulet/core';
import { EventBridgeConnector, publishToEventBridge } from '../src/index.ts';
import { memoryClaimCheck } from '../../core/test/helpers.ts';

const event = (id: string, extra: object = {}): EventEnvelope => ({ id, type: 'p1', partitionKey: id, timestamp: 1, ...extra });

describe('publishToEventBridge', () => {
  const eb = mockClient(EventBridgeClient);
  beforeEach(() => {
    eb.reset();
    clearClients();
    vi.stubEnv('AWS_REGION', 'us-west-2');
    vi.stubEnv('NODE_ENV', 'test');
  });
  afterEach(() => vi.unstubAllEnvs());

  it('tags, batches and publishes', async () => {
    eb.on(PutEventsCommand).resolves({ FailedEntryCount: 0, Entries: [{ EventId: 'e' }] });
    const uows = [1, 2, 3].map((i) => ({ pipeline: 'p', emit: event(`${i}`) }));
    const out = await strop(uows).through(publishToEventBridge({ busName: 'b1', batchSize: 2 })).toArray();

    expect(out.map((u) => u.emit?.id)).toEqual(['1', '2', '3']);
    const calls = eb.commandCalls(PutEventsCommand).map((c) => c.args[0].input);
    expect(calls.map((c) => c.Entries?.length)).toEqual([2, 1]);
    const entry = calls[0]?.Entries?.[0];
    expect(entry).toMatchObject({ EventBusName: 'b1', Source: 'custom', DetailType: 'p1' });
    expect(JSON.parse(entry?.Detail ?? '')).toEqual(out[0]?.emit);
    expect(out[0]?.emit.tags).toMatchObject({ pipeline: 'p', region: 'us-west-2', skip: 'true' });
    expect(out[0]?.publishResponse).toEqual({ Entries: [{ EventId: 'e' }], attempts: 1 });
  });

  it('reads the bus name and source from the environment at each request', async () => {
    eb.on(PutEventsCommand).resolves({ FailedEntryCount: 0, Entries: [] });
    const publish = publishToEventBridge(); // created before the env is set, as at module load
    vi.stubEnv('BUS_NAME', 'late-bus');
    vi.stubEnv('BUS_SRC', 'svc');
    await strop([{ emit: event('1') }]).through(publish).toArray();
    expect(eb.commandCalls(PutEventsCommand)[0]?.args[0].input.Entries?.[0]).toMatchObject({ EventBusName: 'late-bus', Source: 'svc' });
  });

  it('claim-checks events too large to publish, when given a claim check', async () => {
    eb.on(PutEventsCommand).resolves({ FailedEntryCount: 0, Entries: [] });
    const claimCheck = memoryClaimCheck();
    const big = event('2', { data: 'x'.repeat(500) });
    const out = await strop([{ emit: event('1') }, { emit: big }])
      .through(publishToEventBridge({ maxRequestSize: 400, claimCheck }))
      .toArray();
    expect(out).toHaveLength(2);
    const details = eb.commandCalls(PutEventsCommand).flatMap((c) => c.args[0].input.Entries ?? []).map((e) => JSON.parse(e.Detail ?? ''));
    expect(details[1]).toMatchObject({ id: '2', s3: { bucket: 'mem', key: '2' } });
    expect(details[1]).not.toHaveProperty('data');
    expect(claimCheck.stored.get('2')).toMatchObject({ data: 'x'.repeat(500) });
  });

  it('passes on uows without an event, and uses the endpoint id', async () => {
    eb.on(PutEventsCommand).resolves({ FailedEntryCount: 0, Entries: [] });
    const out = await strop([{ emit: undefined }, { emit: event('1') }])
      .through(publishToEventBridge({ endpointId: 'ep' }))
      .toArray();
    expect(out).toHaveLength(2);
    expect(out[0]?.publishResponse).toBeUndefined();
    expect(eb.commandCalls(PutEventsCommand)[0]?.args[0].input.EndpointId).toBe('ep');
  });

  it('compresses large values, but not the record of a fault event', async () => {
    eb.on(PutEventsCommand).resolves({ FailedEntryCount: 0, Entries: [] });
    const big = 'x'.repeat(200);
    const fault = event('f', { type: 'fault', uow: { record: big } });
    const out = await strop([{ emit: event('1', { data: big }) }, { emit: fault }])
      .through(publishToEventBridge({ compressionThreshold: 100 }))
      .toArray();
    const [plain, faultEntry] = out.map((u) => u.publishRequestEntry?.Detail ?? '');
    expect(plain).not.toContain(big);
    expect(JSON.parse(plain ?? '', decompress)).toMatchObject({ data: big });
    expect(faultEntry).toContain(big);
  });

  it('faults a failed batch and an oversized event', async () => {
    eb.on(PutEventsCommand).rejects(new Error('down'));
    const errors: Fault[] = [];
    const out = await strop([{ emit: event('1') }, { emit: event('2', { data: 'x'.repeat(500) }) }])
      .through(publishToEventBridge({ maxRequestSize: 400 }))
      .errors((e) => void errors.push(e as Fault))
      .toArray();
    expect(out).toEqual([]);
    expect(errors.map((e) => e.message)).toEqual([expect.stringContaining('exceeded max: 400'), 'down']);
    expect(errors[1]?.uow).toMatchObject({ batch: [{ emit: { id: '1' } }] });
  });
});

describe('EventBridgeConnector', () => {
  const eb = mockClient(EventBridgeClient);
  beforeEach(() => {
    eb.reset();
    clearClients();
  });

  it('retries failed entries and gives up after maxRetries', async () => {
    eb.on(PutEventsCommand)
      .resolvesOnce({ FailedEntryCount: 1, Entries: [{ EventId: '1' }, { ErrorCode: 'Throttled' }] })
      .resolvesOnce({ FailedEntryCount: 0, Entries: [{ EventId: '2' }] });
    const connector = new EventBridgeConnector({ retryConfig: { maxRetries: 1, retryWait: 1 } });
    const entries = [{ Detail: '1' }, { Detail: '2' }];
    expect(await connector.putEvents({ Entries: entries })).toEqual({ Entries: [{ EventId: '1' }, { EventId: '2' }], attempts: 2 });
    expect(eb.commandCalls(PutEventsCommand)[1]?.args[0].input.Entries).toEqual([{ Detail: '2' }]);

    eb.reset();
    eb.on(PutEventsCommand).resolves({ FailedEntryCount: 1, Entries: [{ ErrorCode: 'Throttled' }] });
    await expect(connector.putEvents({ Entries: [{ Detail: '1' }] })).rejects.toThrow('Failed batch requests');
    expect(eb.commandCalls(PutEventsCommand)).toHaveLength(2);
  });
});

describe('publishToEventBridge: edge cases', () => {
  const eb = mockClient(EventBridgeClient);
  beforeEach(() => {
    eb.reset();
    clearClients();
  });

  it('passes on uows without an event (or an empty one) when claim-checking', async () => {
    eb.on(PutEventsCommand).resolves({ FailedEntryCount: 0, Entries: [] });
    const out = await strop([{}, { emit: {} as EventEnvelope }, { emit: event('1') }])
      .through(publishToEventBridge({ claimCheck: memoryClaimCheck() }))
      .toArray();
    expect(out).toHaveLength(3);
  });

  it('EventBridgeConnector: a response without Entries', async () => {
    eb.on(PutEventsCommand).resolves({ FailedEntryCount: 0 });
    expect(await new EventBridgeConnector({}).putEvents({ Entries: [{ Detail: '1' }] })).toEqual({ Entries: [], attempts: 1 });
  });
});
