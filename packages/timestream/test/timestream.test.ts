import { strop } from 'strop';
import { TimestreamWriteClient, WriteRecordsCommand } from '@aws-sdk/client-timestream-write';
import { mockClient } from 'aws-sdk-client-mock';
import { beforeEach, describe, expect, it } from 'vitest';
import { Fault, clearClients, type Uow } from '@ryvulet/core';
import { timestream, writeRecords } from '../src/index.ts';

type Events = { 'thing-measured': { thing: { id: string; value: number } }; 'thing-deleted': { thing: { id: string } } };
const { materializeTimestream } = timestream<Events>();

describe('timestream', () => {
  const ts = mockClient(TimestreamWriteClient);
  beforeEach(() => {
    ts.reset();
    clearClients();
  });

  it('materializeTimestream writes records for matching events', async () => {
    ts.on(WriteRecordsCommand).resolves({ RecordsIngested: { Total: 1 } });
    const rule = materializeTimestream({
      id: 'ts1',
      eventType: 'thing-measured',
      toWriteRequest: (uow) => ({
        DatabaseName: 'db',
        TableName: 't',
        Records: [{ MeasureName: 'value', MeasureValue: `${uow.event.thing.value}`, Time: `${uow.event.timestamp}` }],
      }),
    });
    const uows: Uow[] = [
      { record: {}, pipeline: 'ts1', event: { id: '1', type: 'thing-measured', timestamp: 5, thing: { id: 'a', value: 42 } } as never },
      { record: {}, pipeline: 'ts1', event: { id: '2', type: 'thing-deleted', timestamp: 6, thing: { id: 'a' } } as never },
    ];
    const out = await strop(uows).through(rule.pipeline).toArray();
    expect(out).toHaveLength(1);
    expect(out[0]).toMatchObject({ writeResponse: { RecordsIngested: { Total: 1 } } });
    expect(ts.commandCalls(WriteRecordsCommand)[0]?.args[0].input.Records).toEqual([{ MeasureName: 'value', MeasureValue: '42', Time: '5' }]);
  });

  it('writeRecords passes uows without a request and faults a failed one', async () => {
    ts.on(WriteRecordsCommand).rejects(new Error('rejected'));
    const errors: Error[] = [];
    const out = await strop([{}, { writeRequest: { DatabaseName: 'db', TableName: 't', Records: [] } }])
      .through(writeRecords({ parallel: 1 }))
      .errors((e) => void errors.push(e))
      .toArray();
    expect(out).toEqual([{}]);
    expect(errors[0]).toBeInstanceOf(Fault);
  });
});
