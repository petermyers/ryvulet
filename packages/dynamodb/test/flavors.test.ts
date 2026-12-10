import { strop, type Stream } from 'strop';
import {
  DynamoDBDocumentClient,
  PutCommand,
  QueryCommand,
  ScanCommand,
  UpdateCommand,
} from '@aws-sdk/lib-dynamodb';
import { mockClient } from 'aws-sdk-client-mock';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import {
  assemble,
  clearClients,
  type EventEnvelope,
  type Publisher,
  type PublishUow,
  type Rule,
  type SourceUow,
  setDefaultPublish,
} from '@ryvulet/core';
import { dynamodb, expired, fromDynamodb, toDynamodbRecords, ttl, updateExpression } from '../src/index.ts';

type ThingItem = { pk: string; sk: string; discriminator: string; name: string; timestamp: number; latched?: boolean | null };
type Thing = { id: string; name: string };
type Events = {
  'thing-created': { raw: { new: ThingItem } };
  'thing-updated': { raw: { new: ThingItem; old: ThingItem } };
  'thing-submitted': { thing: Thing };
  'thing-approved': { thing: Thing };
  'job-created': { raw: { new: { pk: string; sk: string } } };
  'thing-reminder': { thing: Thing };
};
const { cdc, collect, correlate, evaluate, job, update } = dynamodb<Events>();

const ddb = mockClient(DynamoDBDocumentClient);
beforeEach(() => {
  ddb.reset();
  clearClients();
  vi.stubEnv('AWS_REGION', 'us-west-2');
  vi.stubEnv('EVENT_TABLE_NAME', 'events');
});
afterEach(() => vi.unstubAllEnvs());

/** A publisher that records what it is given. */
function recorder(): { published: EventEnvelope[]; publish: Publisher } {
  const published: EventEnvelope[] = [];
  const publish: Publisher = <U extends PublishUow>(uows: Stream<U>) => uows.tap((u) => void (u.emit && published.push(u.emit)));
  return { published, publish };
}

const run = (source: Stream<SourceUow>, ...rules: Rule[]) => assemble(source, rules).toArray();

const thing = (overrides: Partial<ThingItem> = {}): ThingItem => ({
  pk: '1',
  sk: 'thing',
  discriminator: 'thing',
  name: 'Thing One',
  timestamp: 1548967022000,
  ...overrides,
});

const submitted: EventEnvelope & Events['thing-submitted'] = {
  id: 'e1',
  type: 'thing-submitted',
  partitionKey: '1',
  timestamp: 1548967022000,
  thing: { id: '1', name: 'Thing One' },
};

/** The change event for `collect` storing `event`. */
const collectedInsert = (event: EventEnvelope, extra: Record<string, unknown> = {}) =>
  toDynamodbRecords([
    {
      timestamp: 1548967023,
      keys: { pk: event.id, sk: 'EVENT' },
      newImage: { pk: event.id, sk: 'EVENT', discriminator: 'EVENT', data: event.partitionKey, ttl: 1549053422, timestamp: event.timestamp, event, ...extra },
    },
  ]);

describe('cdc', () => {
  it('publishes an event per change, from toEvent, keeping the change event envelope', async () => {
    const { published, publish } = recorder();
    const rule = cdc({
      id: 'cdc1',
      eventType: 'thing-created',
      publish,
      toEvent: (uow) => ({ type: 'thing-submitted', thing: { id: uow.event.raw.new.pk, name: uow.event.raw.new.name } }),
    });
    const events = toDynamodbRecords([
      { timestamp: 1, keys: { pk: '1', sk: 'thing' }, newImage: thing() },
      { timestamp: 1, keys: { pk: '2', sk: 'thing' }, newImage: thing({ pk: '2', latched: true }) }, // a listener's change
    ]);
    await run(fromDynamodb(events), rule);
    expect(published).toEqual([
      expect.objectContaining({ id: '0', type: 'thing-submitted', partitionKey: '1', timestamp: 1548967022000, thing: { id: '1', name: 'Thing One' } }),
    ]);
    expect(published[0]).not.toHaveProperty('raw');
  });

  it('publishes the change event itself without toEvent, and queries related items', async () => {
    ddb.on(QueryCommand).resolves({ Items: [{ pk: '1', sk: 'thing' }] });
    const { published, publish } = recorder();
    const out = await run(
      fromDynamodb(toDynamodbRecords([{ timestamp: 1, keys: { pk: '1', sk: 'thing' }, newImage: thing() }])),
      cdc({ id: 'cdc2', eventType: /thing-/, publish, queryRelated: true }),
    );
    expect(published.map((e) => e.type)).toEqual(['thing-created']);
    expect(ddb.commandCalls(QueryCommand)[0]?.args[0].input).toMatchObject({ TableName: 'events', ExpressionAttributeValues: { ':pk': '1' } });
    expect(out[0]).toMatchObject({ queryResponse: [{ pk: '1', sk: 'thing' }] });
  });

  it('types toEvent against the service events', () => {
    const { publish } = recorder();
    // @ts-expect-error not a declared event type
    cdc({ id: 'x', eventType: 'thing-created', publish, toEvent: () => ({ type: 'nope' }) });
    // @ts-expect-error thing-submitted needs a thing
    cdc({ id: 'y', eventType: 'thing-created', publish, toEvent: () => ({ type: 'thing-submitted' }) });
  });
});

describe('collect', () => {
  it('stores each event once, keyed by id and correlated by partitionKey', async () => {
    ddb.on(PutCommand).resolves({});
    const source = strop<SourceUow>([{ record: { kinesis: { sequenceNumber: 's1' } }, event: { ...submitted, raw: { new: {} } } }]);
    await run(source, collect({ id: 'clt1', eventType: ['thing-submitted'], expire: true }));
    const item = ddb.commandCalls(PutCommand)[0]?.args[0].input;
    expect(item).toEqual({
      TableName: 'events',
      Item: {
        pk: 'e1',
        sk: 'EVENT',
        discriminator: 'EVENT',
        timestamp: submitted.timestamp,
        awsregion: 'us-west-2',
        sequenceNumber: 's1',
        ttl: ttl(submitted.timestamp, 33),
        expire: true,
        data: '1',
        event: submitted, // without raw
      },
    });
  });

  it('uses a correlation key of the rule', async () => {
    ddb.on(PutCommand).resolves({});
    await run(
      strop<SourceUow>([{ record: {}, event: submitted }]),
      collect({ id: 'clt2', eventType: 'thing-submitted', correlationKey: (uow) => `thing:${uow.event.thing.id}`, ttl: 1 }),
    );
    expect(ddb.commandCalls(PutCommand)[0]?.args[0].input.Item).toMatchObject({ data: 'thing:1', ttl: ttl(submitted.timestamp, 1) });
  });
});

describe('correlate', () => {
  it('stores collected events again under the correlation key', async () => {
    ddb.on(PutCommand).resolves({});
    await run(
      fromDynamodb(collectedInsert(submitted, { sequenceNumber: 's1' })),
      correlate({ id: 'crl1', eventType: 'thing-submitted', correlationKey: (uow) => uow.event.thing.name, correlationKeySuffix: 'x' }),
    );
    expect(ddb.commandCalls(PutCommand)[0]?.args[0].input.Item).toEqual({
      pk: 'Thing One.x',
      sk: 'e1',
      discriminator: 'CORREL',
      timestamp: submitted.timestamp,
      awsregion: 'us-west-2',
      sequenceNumber: 's1',
      ttl: 1549053422, // the collected event's
      expire: undefined,
      suffix: 'x',
      ruleId: 'crl1',
      event: submitted,
    });
  });
});

describe('evaluate', () => {
  it('emits a higher-order event for each collected event', async () => {
    const { published, publish } = recorder();
    await run(fromDynamodb(collectedInsert(submitted)), evaluate({ id: 'eval1', eventType: 'thing-submitted', emit: 'thing-approved', publish }));
    expect(published).toEqual([
      expect.objectContaining({
        id: '0.eval1',
        type: 'thing-approved',
        partitionKey: '1',
        timestamp: submitted.timestamp,
        thing: submitted.thing,
        triggers: [{ id: 'e1', type: 'thing-submitted', timestamp: submitted.timestamp }],
      }),
    ]);
  });

  it('evaluates an expression over the correlated events, and emits what the rule makes', async () => {
    const approved = { ...submitted, id: 'e0', type: 'thing-approved' as const };
    ddb.on(QueryCommand).resolves({ Items: [{ event: approved }, { event: submitted }] });
    const { published, publish } = recorder();
    const rule = evaluate({
      id: 'eval2',
      eventType: 'thing-submitted',
      publish,
      expression: (uow) => uow.correlated.filter((e) => e.type === 'thing-approved'),
      emit: (uow, template) => [1, 2].map((n) => ({ ...template, id: `${template.id}.${n}`, type: 'thing-reminder' as const, thing: uow.event.thing })),
    });
    await run(fromDynamodb(collectedInsert(submitted)), rule);
    expect(ddb.commandCalls(QueryCommand)[0]?.args[0].input).toMatchObject({ IndexName: 'DataIndex', ExpressionAttributeValues: { ':data': '1' } });
    expect(published.map((e) => [e.id, e.type, e.triggers?.map((t) => t.id)])).toEqual([
      ['0.eval2.1', 'thing-reminder', ['e0']],
      ['0.eval2.2', 'thing-reminder', ['e0']],
    ]);

    ddb.reset();
    ddb.on(QueryCommand).resolves({ Items: [{ event: submitted }] });
    published.length = 0;
    await run(fromDynamodb(collectedInsert(submitted)), rule);
    expect(published).toEqual([]);
  });

  it('only evaluates correlations with its suffix', async () => {
    ddb.on(QueryCommand).resolves({ Items: [] });
    const { published, publish } = recorder();
    const correlation = toDynamodbRecords([
      {
        timestamp: 1,
        keys: { pk: 'k.s1', sk: 'e1' },
        newImage: { pk: 'k.s1', sk: 'e1', discriminator: 'CORREL', suffix: 's1', ttl: 1, timestamp: 1, event: submitted },
      },
    ]);
    const rule = (id: string, suffix?: string) =>
      evaluate({ id, eventType: 'thing-submitted', publish, expression: () => true, emit: 'thing-approved', ...(suffix ? { correlationKeySuffix: suffix } : {}) });
    await run(fromDynamodb(correlation), rule('none'), rule('s1', 's1'), rule('s2', 's2'));
    expect(published.map((e) => [e.id, e.partitionKey])).toEqual([['0.s1', 'k']]);
    expect(ddb.commandCalls(QueryCommand)[0]?.args[0].input.ExpressionAttributeValues).toEqual({ ':pk': 'k.s1' });
  });
});

describe('update', () => {
  it('reacts to collected events: queries, splits, and updates each related item', async () => {
    ddb.on(QueryCommand).resolves({ Items: [{ pk: 'a', sk: 'x' }, { pk: 'b', sk: 'x' }] });
    ddb.on(UpdateCommand).resolves({});
    const rule = update({
      id: 'upd1',
      eventType: 'thing-submitted',
      toQueryRequest: (uow) => ({ KeyConditionExpression: '#pk = :pk', ExpressionAttributeValues: { ':pk': uow.event.thing.id } }),
      splitOn: (uow) => uow.queryResponse ?? [],
      toUpdateRequest: (uow) => ({ Key: { pk: uow.split['pk'], sk: uow.split['sk'] }, ...updateExpression({ name: uow.event.thing.name }) }),
    });
    const out = await run(fromDynamodb(collectedInsert(submitted)), rule);
    expect(out).toHaveLength(2);
    expect(ddb.commandCalls(UpdateCommand).map((c) => c.args[0].input.Key)).toEqual([
      { pk: 'a', sk: 'x' },
      { pk: 'b', sk: 'x' },
    ]);
  });

  it('skips latched changes unless skipLatched', async () => {
    ddb.on(UpdateCommand).resolves({});
    const events = () => fromDynamodb(toDynamodbRecords([{ timestamp: 1, keys: { pk: '1', sk: 'thing' }, newImage: thing({ latched: true }) }]));
    const rule = (skipLatched: boolean) =>
      update({ id: 'upd2', eventType: 'thing-created', skipLatched, toUpdateRequest: (uow) => ({ Key: { pk: uow.event.raw.new.pk } }) });
    await run(events(), rule(false));
    expect(ddb.commandCalls(UpdateCommand)).toHaveLength(0);
    await run(events(), rule(true));
    expect(ddb.commandCalls(UpdateCommand)).toHaveLength(1);
  });
});

describe('expired', () => {
  const removal = (removedAt: number, expire: unknown) =>
    fromDynamodb(
      toDynamodbRecords([
        {
          timestamp: removedAt,
          keys: { pk: 'e1', sk: 'EVENT' },
          oldImage: { pk: 'e1', sk: 'EVENT', discriminator: 'EVENT', ttl: 1549053422, expire, timestamp: submitted.timestamp, event: submitted },
          ttlDelete: true,
        },
      ]),
    );

  it('emits <type>-expired (or the expire type) when the TTL removes a collected event', async () => {
    const { published, publish } = recorder();
    await run(removal(1549053423, true), expired({ publish }));
    await run(removal(1549053423, 'thing-reminder'), expired({ publish }));
    expect(published).toEqual([
      expect.objectContaining({
        id: '0',
        type: 'thing-submitted-expired',
        timestamp: 1549053422 * 1000 + (submitted.timestamp % 1000),
        thing: submitted.thing,
        triggers: [{ id: 'e1', type: 'thing-submitted', timestamp: submitted.timestamp }],
      }),
      expect.objectContaining({ type: 'thing-reminder' }),
    ]);
  });

  it('ignores early deletes and events not flagged to expire', async () => {
    const { published, publish } = recorder();
    await run(removal(1549053421, true), expired({ publish }));
    await run(removal(1549053423, false), expired({ publish }));
    expect(published).toEqual([]);
  });
});

describe('job', () => {
  it('scans for items, updates and publishes for each, and records the cursor once', async () => {
    ddb.on(ScanCommand).resolves({ Items: [{ pk: 'a', status: 'APPROVED' }, { pk: 'b', status: 'APPROVED' }, { pk: 'c', status: 'NEW' }] });
    ddb.on(UpdateCommand).resolves({});
    const { published, publish } = recorder();
    const rule = job({
      id: 'job1',
      eventType: 'job-created',
      publish,
      toScanRequest: () => ({ FilterExpression: '#status = :status' }),
      filters: [(uow) => uow.scanResponse?.Item['status'] === 'APPROVED'],
      toUpdateRequest: (uow) => ({ Key: { pk: uow.scanResponse?.Item['pk'] }, ...updateExpression({ done: true }) }),
      toEvent: (uow) => ({
        id: `${uow.event.id}.${String(uow.scanResponse?.Item['pk'])}`,
        type: 'thing-reminder',
        timestamp: uow.event.timestamp,
        thing: { id: String(uow.scanResponse?.Item['pk']), name: '' },
      }),
      toCursorUpdateRequest: (uow) => ({ Key: { pk: uow.event.raw.new.pk, sk: uow.event.raw.new.sk }, ...updateExpression({ done: true }) }),
    });
    const out = await run(fromDynamodb(toDynamodbRecords([{ timestamp: 1, keys: { pk: 'j1', sk: 'job' }, newImage: { pk: 'j1', sk: 'job', discriminator: 'job', timestamp: 1 } }])), rule);
    expect(published.map((e) => e.id)).toEqual(['0.a', '0.b']);
    expect(ddb.commandCalls(UpdateCommand).map((c) => c.args[0].input.Key)).toEqual([{ pk: 'a' }, { pk: 'b' }, { pk: 'j1', sk: 'job' }]);
    expect(out).toHaveLength(2);
    expect(out.map((u) => 'cursorUpdateRequest' in u)).toEqual([false, true]);
  });

  it('needs a publisher for toEvent: its own, else the default', async () => {
    ddb.on(ScanCommand).resolves({ Items: [{ pk: 'a' }] });
    const created = () => fromDynamodb(toDynamodbRecords([{ timestamp: 1, keys: { pk: 'j1', sk: 'job' }, newImage: { pk: 'j1', sk: 'job', discriminator: 'job', timestamp: 1 } }]));
    const rule = job({
      id: 'j',
      eventType: 'job-created',
      toScanRequest: () => ({}),
      toEvent: (uow) => ({ id: 'r1', type: 'thing-reminder', timestamp: uow.event.timestamp, thing: { id: 'a', name: '' } }),
    });
    expect(() => run(created(), rule)).toThrow('job rule j has no publisher');
    const { published, publish } = recorder();
    setDefaultPublish(publish);
    try {
      await run(created(), rule);
      expect(published.map((e) => e.id)).toEqual(['r1']);
    } finally {
      setDefaultPublish(undefined);
    }
  });
});

describe('flavor options and edge cases', () => {
  const plain = (overrides: Partial<EventEnvelope> = {}): Stream<SourceUow> =>
    strop<SourceUow>([{ record: {}, event: { id: 'x1', type: 'thing-created', timestamp: 5, ...overrides } }]);

  it('cdc: a query of the rule; toEvent on an event without partitionKey or tags', async () => {
    ddb.on(QueryCommand).resolves({ Items: [] });
    const { published, publish } = recorder();
    await run(
      plain(),
      cdc({
        id: 'cdc3',
        eventType: 'thing-created',
        publish,
        toQueryRequest: () => ({ KeyConditionExpression: '#pk = :pk', ExpressionAttributeValues: { ':pk': 'q' } }),
        toEvent: () => ({ type: 'thing-submitted', thing: { id: '1', name: 'n' } }),
      }),
    );
    expect(ddb.commandCalls(QueryCommand)).toHaveLength(1);
    expect(published).toEqual([{ id: 'x1', timestamp: 5, type: 'thing-submitted', thing: { id: '1', name: 'n' } }]);
  });

  it('collect: includeRaw keeps raw (when there is one), toPutRequest replaces the item', async () => {
    ddb.on(PutCommand).resolves({});
    const raw = { new: { a: 1 } };
    await run(
      strop<SourceUow>([
        { record: {}, event: { ...submitted, raw } },
        { record: {}, event: { ...submitted, id: 'e2' } },
      ]),
      collect({ id: 'clt3', eventType: 'thing-submitted', includeRaw: true }),
    );
    expect(ddb.commandCalls(PutCommand).map((c) => c.args[0].input.Item?.['event'])).toEqual([{ ...submitted, raw }, { ...submitted, id: 'e2' }]);
    ddb.resetHistory();
    await run(
      strop<SourceUow>([{ record: {}, event: submitted }]),
      collect({ id: 'clt4', eventType: 'thing-submitted', toPutRequest: (u) => ({ Item: { pk: u.key ?? '' } }) }),
    );
    expect(ddb.commandCalls(PutCommand)[0]?.args[0].input.Item).toEqual({ pk: '1' });
  });

  it('correlate: ignores other changes and correlations; applies filters; its own ttl; no suffix', async () => {
    ddb.on(PutCommand).resolves({});
    const correlation = toDynamodbRecords([
      { timestamp: 1, keys: { pk: 'k', sk: 'e1' }, newImage: { pk: 'k', sk: 'e1', discriminator: 'CORREL', ttl: 1, timestamp: 1, event: submitted } },
    ]);
    const other = toDynamodbRecords([{ timestamp: 1, keys: { pk: '1', sk: 'thing' }, newImage: thing() }]);
    const rule = (filter: boolean) =>
      correlate({ id: 'crl2', eventType: 'thing-submitted', correlationKey: (u) => u.event.thing.id, ttl: 2, filters: [() => filter] });
    await run(fromDynamodb(correlation), rule(true));
    await run(fromDynamodb(other), rule(true));
    await run(fromDynamodb(collectedInsert(submitted)), rule(false));
    expect(ddb.commandCalls(PutCommand)).toHaveLength(0);
    await run(fromDynamodb(collectedInsert(submitted)), rule(true));
    expect(ddb.commandCalls(PutCommand)[0]?.args[0].input.Item).toMatchObject({ pk: '1', ttl: ttl(submitted.timestamp, 2), suffix: undefined });
  });

  it('evaluate: ignores other changes; applies filters; an expression returning one event', async () => {
    ddb.on(QueryCommand).resolves({ Items: [{ event: submitted }] });
    const { published, publish } = recorder();
    const rule = (filter: boolean) =>
      evaluate({
        id: 'eval3',
        eventType: 'thing-submitted',
        publish,
        filters: [() => filter],
        expression: (u) => u.correlated[0],
        emit: 'thing-approved',
      });
    await run(fromDynamodb(toDynamodbRecords([{ timestamp: 1, keys: { pk: '1', sk: 'thing' }, newImage: thing() }])), rule(true));
    await run(fromDynamodb(collectedInsert(submitted)), rule(false));
    expect(published).toEqual([]);
    await run(fromDynamodb(collectedInsert(submitted)), rule(true));
    expect(published.map((e) => e.triggers?.map((t) => t.id))).toEqual([['e1']]);
  });

  it('expired: <type>.expired for dotted event types', async () => {
    const { published, publish } = recorder();
    const event = { ...submitted, type: 'thing.submitted' };
    await run(
      fromDynamodb(
        toDynamodbRecords([
          {
            timestamp: 1549053423,
            keys: { pk: 'e1', sk: 'EVENT' },
            oldImage: { pk: 'e1', sk: 'EVENT', discriminator: 'EVENT', ttl: 1549053422, expire: true, timestamp: event.timestamp, event },
            ttlDelete: true,
          },
        ]),
      ),
      expired({ publish }),
    );
    expect(published.map((e) => e.type)).toEqual(['thing.submitted.expired']);
  });

  it('job: without publish; a cursor update may be skipped; the default cursor key without an image', async () => {
    ddb.on(ScanCommand).resolves({ Items: [{ pk: 'a' }] });
    ddb.on(UpdateCommand).resolves({});
    const out = await run(
      strop<SourceUow>([{ record: {}, event: { id: 'j', type: 'job-created', timestamp: 1 } }]),
      job({ id: 'job2', eventType: 'job-created', toScanRequest: () => ({}), toCursorUpdateRequest: () => undefined }),
    );
    expect(out).toEqual([expect.objectContaining({ cursorUpdateRequest: undefined, cursorUpdateResponse: undefined })]);
    expect(ddb.commandCalls(UpdateCommand)).toHaveLength(0);
  });
});

describe('setDefaultPublish', () => {
  afterEach(() => setDefaultPublish(undefined));

  it('cdc, evaluate and expired use the default publisher unless the rule has one', async () => {
    const fallback = recorder();
    const own = recorder();
    setDefaultPublish(fallback.publish);
    const change = () => fromDynamodb(toDynamodbRecords([{ timestamp: 1, keys: { pk: '1', sk: 'thing' }, newImage: thing() }]));
    await run(change(), cdc({ id: 'd1', eventType: 'thing-created' }));
    await run(change(), cdc({ id: 'd2', eventType: 'thing-created', publish: own.publish }));
    await run(fromDynamodb(collectedInsert(submitted)), evaluate({ id: 'd3', eventType: 'thing-submitted', emit: 'thing-approved' }));
    expect(fallback.published.map((e) => e.type)).toEqual(['thing-created', 'thing-approved']);
    expect(own.published.map((e) => e.type)).toEqual(['thing-created']);
    expect(expired().id).toBe('expired');
  });

  it('a rule without a publisher fails when it runs', () => {
    const change = fromDynamodb(toDynamodbRecords([{ timestamp: 1, keys: { pk: '1', sk: 'thing' }, newImage: thing() }]));
    expect(() => run(change, cdc({ id: 'd4', eventType: 'thing-created' }))).toThrow('cdc rule d4 has no publisher');
    expect(() => run(fromDynamodb(collectedInsert(submitted)), evaluate({ id: 'd5', eventType: 'thing-submitted', emit: 'thing-approved' }))).toThrow(
      'evaluate rule d5 has no publisher',
    );
    expect(() => run(fromDynamodb(collectedInsert(submitted)), expired())).toThrow('expired rule expired has no publisher');
  });
});

describe('compact', () => {
  it('gives rule callbacks the compacted group as a typed uow.batch', async () => {
    ddb.on(UpdateCommand).resolves({});
    const { publish } = recorder();
    const counts: number[] = [];
    const rule = cdc({
      id: 'cmp1',
      eventType: 'thing-updated',
      compact: true,
      publish,
      toEvent: (uow) => {
        counts.push(uow.batch?.length ?? 0);
        return { type: 'thing-approved', thing: { id: uow.event.raw.new.pk, name: uow.batch?.at(-1)?.event.raw.new.name ?? '' } };
      },
    });
    const change = (timestamp: number, name: string) => ({
      timestamp,
      keys: { pk: '1', sk: 'thing' },
      newImage: thing({ name, timestamp }),
      oldImage: thing(),
    });
    await run(fromDynamodb(toDynamodbRecords([change(2, 'b'), change(1, 'a'), change(3, 'c')])), rule);
    expect(counts).toEqual([3]);
  });
});
