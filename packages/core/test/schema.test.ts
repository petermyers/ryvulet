import { strop, type Stream } from 'strop';
import { describe, expect, it } from 'vitest';
import { z } from 'zod';
import {
  assemble,
  pipeline,
  SchemaValidationError,
  validate,
  type EventSchemas,
  type PublishUow,
  type SourceRecord,
  type SourceUow,
  type StandardSchemaV1,
} from '../src/index.ts';

type Thing = { id: string; name: string };
type Events = {
  'thing-submitted': { thing: Thing };
  'thing-approved': { thing: Thing };
  'thing-deleted': { reason: string };
};

const ThingPayload = z.object({ thing: z.object({ id: z.string(), name: z.string().trim() }) });
// One schema for every type with the same payload.
const schemas: EventSchemas<Events> = { 'thing-submitted': ThingPayload, 'thing-approved': ThingPayload };
// A schema must output the payload its type declares.
// @ts-expect-error: thing-deleted carries { reason }, not { thing }
const mismatched: EventSchemas<Events> = { 'thing-deleted': ThingPayload };
void mismatched;

function recorder() {
  const faults: Array<{ err: { name: string; message: string } }> = [];
  const publish = <U extends PublishUow>(uows: Stream<U>): Stream<U> =>
    uows.tap((u) => void faults.push(u.emit as unknown as (typeof faults)[number]));
  return { faults, publish };
}

const uow = (id: string, type: string, payload: object): SourceUow => {
  const event = { id, type, timestamp: 1, ...payload };
  return { record: { id }, event };
};

describe('schemas', () => {
  const seen: unknown[] = [];
  const rule = pipeline<Events>()({
    id: 'p',
    eventType: /.*/,
    pipeline: (uows) => uows.tap((u) => void seen.push(u.event)),
  });

  it('validates events before the rules, faulting those that do not match', async () => {
    seen.length = 0;
    const { faults, publish } = recorder();
    const out = await assemble(
      strop([
        uow('1', 'thing-submitted', { thing: { id: 'a', name: ' One ' } }),
        uow('2', 'thing-approved', { thing: { id: 'b' } }),
        uow('3', 'thing-deleted', { anything: true }),
      ]),
      [rule],
      { publish, schemas },
    ).toArray();
    expect(out.map((u) => u.event.id)).toEqual(['1', '3']);
    // The schema's output is merged over the event: the envelope is kept, the name trimmed.
    expect(seen[0]).toEqual({ id: '1', type: 'thing-submitted', timestamp: 1, thing: { id: 'a', name: 'One' } });
    expect(faults).toHaveLength(1);
    expect(faults[0]?.err).toMatchObject({
      name: 'SchemaValidationError',
      message: expect.stringContaining('Event 2 (thing-approved) doesn\'t match its schema: thing.name:'),
    });
  });

  it('passes record-only uows through, and supports async schemas', async () => {
    const asyncSchema: StandardSchemaV1<unknown, { n: number }> = {
      '~standard': { version: 1, vendor: 'test', validate: async (v) => ({ value: { n: Number((v as { n: string }).n) } }) },
    };
    const records = await assemble(strop<SourceRecord>([{ record: 'r' }]), [pipeline({ id: 'r', pipeline: (u) => u })], {
      schemas: { x: asyncSchema },
    }).toArray();
    expect(records).toEqual([{ record: 'r', pipeline: 'r' }]);
    expect(await validate(asyncSchema, { n: '2' }, 'it')).toEqual({ n: 2 });
  });

  it('names the subject and each issue path in the error', async () => {
    const schema: StandardSchemaV1 = {
      '~standard': {
        version: 1,
        vendor: 'test',
        validate: () => ({ issues: [{ message: 'bad', path: ['a', { key: 0 }] }, { message: 'worse' }] }),
      },
    };
    const error = await validate(schema, {}, 'Thing').catch((e: unknown) => e);
    expect(error).toBeInstanceOf(SchemaValidationError);
    expect((error as SchemaValidationError).message).toBe("Thing doesn't match its schema: a.0: bad; worse");
    expect((error as SchemaValidationError).issues).toHaveLength(2);
  });
});
