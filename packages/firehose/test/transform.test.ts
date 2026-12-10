import type { Stream } from 'strop';
import { describe, expect, it } from 'vitest';
import { pipeline, type PublishUow } from '@ryvulet/core';
import { firehose, firehoseHandler, spreadDateTime, toFirehoseRecords } from '../src/index.ts';
import { memoryClaimCheck } from '../../core/test/helpers.ts';

type Events = {
  'thing-created': { thing: { id: string; name: string } };
  'thing-deleted': { thing: { id: string } };
};
const { firehoseTransform } = firehose<Events>();
const timestamp = Date.UTC(2026, 0, 2, 3, 4, 5);
const created = { id: 'e1', type: 'thing-created', timestamp, thing: { id: '1', name: 'one' } };
const deleted = { id: 'e2', type: 'thing-deleted', timestamp, thing: { id: '1' } };
const decode = (data: string | undefined): unknown => JSON.parse(Buffer.from(data ?? '', 'base64').toString());

describe('spreadDateTime', () => {
  it('splits a timestamp into zero-padded UTC parts', () => {
    expect(spreadDateTime(timestamp)).toEqual({ year: '2026', month: '01', day: '02', hour: '03', minute: '04' });
  });
});

describe('firehoseHandler with firehoseTransform', () => {
  it('answers Ok for transformed records, with default partition keys, and Dropped for the rest', async () => {
    const rule = firehoseTransform({
      id: 't1',
      eventType: 'thing-created',
      tableName: 'things',
      transform: (uow) => ({ id: uow.event.thing.id, name: uow.event.thing.name }),
    });
    const event = toFirehoseRecords([created, deleted]);
    const { records } = await firehoseHandler([rule])(event);
    expect(records).toEqual([
      {
        recordId: '0',
        result: 'Ok',
        data: Buffer.from('{"id":"1","name":"one"}\n').toString('base64'),
        metadata: { partitionKeys: { table: 'things', year: '2026', month: '01', day: '02', hour: '03', minute: '04' } },
      },
      { recordId: '1', result: 'Dropped', data: event.records[1]?.data },
    ]);
  });

  it('takes custom metadata, and omits the table without a tableName', async () => {
    const custom = firehoseTransform({
      id: 'custom',
      eventType: 'thing-created',
      transform: (uow) => uow.event.thing,
      metadata: (uow) => ({ partitionKeys: { id: uow.event.thing.id } }),
    });
    const plain = firehoseTransform({ id: 'plain', eventType: /thing-.*/, transform: (uow) => ({ type: uow.event.type }) });
    const [a, b] = (await firehoseHandler([custom])(toFirehoseRecords([created]))).records.concat(
      (await firehoseHandler([plain])(toFirehoseRecords([deleted]))).records,
    );
    expect(a?.metadata).toEqual({ partitionKeys: { id: '1' } });
    expect(b?.metadata).toEqual({ partitionKeys: spreadDateTime(timestamp) });
    expect(decode(b?.data)).toEqual({ type: 'thing-deleted' });
  });

  it('answers with the first rule (in rule order) that transformed a record, ignoring other rules', async () => {
    const first = firehoseTransform({ id: 'first', eventType: 'thing-created', transform: () => ({ by: 'first' }) });
    const second = firehoseTransform({ id: 'second', eventType: 'thing-created', transform: () => ({ by: 'second' }) });
    const other = pipeline<Events>()({ id: 'other', eventType: 'thing-created', pipeline: (uows) => uows });
    const event = toFirehoseRecords([created]);
    expect(decode((await firehoseHandler([other, first, second])(event)).records[0]?.data)).toEqual({ by: 'first' });
    expect(decode((await firehoseHandler([second, first])(event)).records[0]?.data)).toEqual({ by: 'second' });
  });

  it('drops a record whose transform faults, publishing the fault', async () => {
    const published: unknown[] = [];
    const publish = <U extends PublishUow>(uows: Stream<U>): Stream<U> => uows.tap((u) => void published.push(u.emit));
    const rule = firehoseTransform({
      id: 'boom',
      eventType: 'thing-created',
      transform: () => {
        throw new Error('boom');
      },
    });
    const { records } = await firehoseHandler([rule], { publish })(toFirehoseRecords([created]));
    expect(records[0]?.result).toBe('Dropped');
    expect(published).toMatchObject([{ type: 'fault', err: { message: 'boom' } }]);
  });

  it('redeems claim checks', async () => {
    const claimCheck = memoryClaimCheck();
    const pointer = await claimCheck.store(created as never);
    const rule = firehoseTransform({ id: 't', eventType: 'thing-created', transform: (uow) => uow.event.thing });
    const { records } = await firehoseHandler([rule], { claimCheck })(toFirehoseRecords([pointer]));
    expect(decode(records[0]?.data)).toEqual(created.thing);
  });
});
