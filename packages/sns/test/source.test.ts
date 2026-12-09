import { describe, expect, it } from 'vitest';
import { fromSns, toSnsRecords } from '../src/index.ts';

describe('fromSns', () => {
  it('gives a record-only uow per notification', async () => {
    const out = await fromSns(toSnsRecords([{ msg: 'hello', subject: 's', attributes: { a: { Type: 'String', Value: 'b' } } }, { msg: 'two' }])).toArray();
    expect(out.map((u) => [u.record.Sns.Message, u.record.Sns.Subject])).toEqual([
      ['hello', 's'],
      ['two', 'TestSubject'],
    ]);
    expect(out[0]?.record.Sns.MessageAttributes).toEqual({ a: { Type: 'String', Value: 'b' } });
    expect(out[1]?.record.Sns.MessageAttributes).toEqual({});
  });
});
