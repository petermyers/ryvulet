import { describe, expect, it } from 'vitest';
import {
  COMPRESSION_PREFIX,
  Fault,
  compress,
  decompress,
  isRetryableError,
  limitFaultSize,
  toFaultEvent,
  trimAndRedact,
} from '../src/index.ts';

describe('trimAndRedact', () => {
  it('redacts eem fields, summarizes buffers, cuts cycles, and keeps the record', () => {
    const cyclic: Record<string, unknown> = { name: 'loop' };
    cyclic['self'] = cyclic;
    const uow = {
      pipeline: 'p1',
      record: { body: 'raw', ssn: 'kept in the record' },
      event: { id: '1', type: 't', timestamp: 1, ssn: '123', nested: { ssn: '456' }, eem: { fields: ['ssn'] } },
      file: Buffer.from('abc'),
      bytes: new Uint8Array(5),
      cyclic,
      decryptResponse: { secret: true },
    };
    expect(trimAndRedact(uow)).toEqual({
      pipeline: 'p1',
      record: { body: 'raw', ssn: 'kept in the record' },
      event: { id: '1', type: 't', timestamp: 1, ssn: '[REDACTED]', nested: { ssn: '[REDACTED]' }, eem: { fields: ['ssn'] } },
      file: '[BUFFER: 3]',
      bytes: '[TYPED_ARRAY: 5]',
      cyclic: { name: 'loop', self: '[CIRCULAR]' },
    });
  });

  it('prefers the undecrypted event, and trims each uow of a batch', () => {
    const item = (id: string) => ({
      pipeline: 'p',
      record: id,
      event: { id, secret: 'plain' },
      undecryptedEvent: { id, secret: 'cipher', eem: { fields: ['secret'] } },
    });
    expect(trimAndRedact({ batch: [item('1'), item('2')], publishRequest: { secret: 'x' } })).toEqual({
      batch: [
        { pipeline: 'p', record: '1', event: { id: '1', secret: '[REDACTED]', eem: { fields: ['secret'] } } },
        { pipeline: 'p', record: '2', event: { id: '2', secret: '[REDACTED]', eem: { fields: ['secret'] } } },
      ],
      publishRequest: { secret: '[REDACTED]' },
    });
  });
});

describe('compression', () => {
  it('compresses large values and decompresses them back, also nested', () => {
    const big = { text: 'x'.repeat(5000), list: [1, 2, 3] };
    const json = JSON.stringify({ small: 1, big, outer: { big } }, compress({ compressionThreshold: 1000 }));
    const parsed = JSON.parse(json) as { big: string };
    expect(parsed.big.startsWith(COMPRESSION_PREFIX)).toBe(true);
    expect(JSON.parse(json, decompress)).toEqual({ small: 1, big, outer: { big } });
  });

  it('leaves ignored keys, array elements and small values alone', () => {
    const big = 'y'.repeat(5000);
    const json = JSON.stringify({ keep: big, list: [big], small: 'a' }, compress({ compressionThreshold: 10, compressionIgnore: ['keep', 'list'] }));
    const parsed = JSON.parse(json) as { keep: string; list: string[]; small: string };
    expect(parsed.keep).toBe(big);
    expect(parsed.list).toEqual([big]);
    expect(parsed.small).toBe('a');
  });
});

describe('fault events', () => {
  const uow = { pipeline: 'p1', record: { id: 'r1' }, event: { id: 'e1', type: 't', timestamp: 1, payload: 'z'.repeat(2000) } };

  it('describes the original error', () => {
    const fault = toFaultEvent(new Fault(new RangeError('out of range'), uow));
    expect(fault.err).toMatchObject({ name: 'RangeError', message: 'out of range' });
    expect(fault.tags.pipeline).toBe('p1');
    expect(new Fault('a string', uow).message).toBe('a string');
  });

  it('limitFaultSize keeps only the record(s) when too large', () => {
    const fault = toFaultEvent(new Fault(new Error('x'), uow));
    expect(limitFaultSize(fault, { maxRequestSize: 1_000_000 })).toBe(fault);
    expect(limitFaultSize(fault, { maxRequestSize: 500, compressionThreshold: 1_000_000 }).uow).toEqual({ record: { id: 'r1' } });
    const batch = toFaultEvent(new Fault(new Error('x'), { batch: [uow, uow] }));
    expect(limitFaultSize(batch, { maxRequestSize: 500, compressionThreshold: 1_000_000 }).uow).toEqual({
      batch: [{ record: { id: 'r1' } }, { record: { id: 'r1' } }],
    });
  });
});

describe('isRetryableError', () => {
  it('classifies throttling, transient, network and server errors', () => {
    const err = (props: object) => Object.assign(new Error('e'), props);
    expect(isRetryableError(err({ name: 'ThrottlingException' }))).toBe(true);
    expect(isRetryableError(err({ name: 'TimeoutError' }))).toBe(true);
    expect(isRetryableError(err({ code: 'ECONNRESET' }))).toBe(true);
    expect(isRetryableError(err({ $metadata: { httpStatusCode: 503 } }))).toBe(true);
    expect(isRetryableError(err({ $metadata: { httpStatusCode: 429 } }))).toBe(true);
    expect(isRetryableError(err({ $retryable: {} }))).toBe(true);
    expect(isRetryableError(err({ name: 'ValidationException', $metadata: { httpStatusCode: 400 } }))).toBe(false);
    expect(isRetryableError('string')).toBe(false);
  });
});
