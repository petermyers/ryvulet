import { strop } from 'strop';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { Fault, HttpError, fetchHttp, handler, isRetryableError, type SourceRecord } from '../src/index.ts';

afterEach(() => {
  vi.unstubAllGlobals();
  vi.unstubAllEnvs();
});

describe('fetchHttp', () => {
  it('fetches each request, reading the body as asked, with a timeout', async () => {
    const fetch = vi.fn(async (url: string | URL, _init?: RequestInit) =>
      String(url).endsWith('/none') ? new Response(null, { status: 204 }) : new Response(JSON.stringify({ url: String(url) })),
    );
    vi.stubGlobal('fetch', fetch);
    const out = await strop([
      { fetchRequest: { url: 'https://example.com/a', method: 'POST', body: '{}' } },
      { fetchRequest: { url: 'https://example.com/b', responseType: 'text' as const } },
      { fetchRequest: { url: 'https://example.com/none' } },
      {},
    ])
      .through(fetchHttp({ timeout: 50, rate: { num: 10, ms: 10 } }))
      .toArray();
    expect(out.map((u) => u.fetchResponse)).toEqual([{ url: 'https://example.com/a' }, '{"url":"https://example.com/b"}', undefined, undefined]);
    expect(fetch.mock.calls[0]?.[1]).toMatchObject({ method: 'POST', body: '{}', signal: expect.any(AbortSignal) });
  });

  it('faults a non-2xx response with an HttpError, retryable when it is a server error', async () => {
    vi.stubGlobal('fetch', async () => new Response('nope', { status: 503, statusText: 'Service Unavailable' }));
    const errors: Fault[] = [];
    await strop([{ fetchRequest: { url: 'https://example.com' } }])
      .through(fetchHttp())
      .errors((e) => void errors.push(e as Fault))
      .toArray();
    const cause = errors[0]?.cause;
    expect(cause).toBeInstanceOf(HttpError);
    expect(cause).toMatchObject({ status: 503, message: 'HTTP Error Response: 503 Service Unavailable' });
    expect(isRetryableError(cause)).toBe(true);
    expect(isRetryableError(new HttpError(new Response('', { status: 404 })))).toBe(false);
  });
});

describe('handler respond', () => {
  it('answers with what respond returns, else Success', async () => {
    const source = (n: number) => strop<SourceRecord<number>>([{ record: n }]);
    expect(await handler(source, [])(1)).toBe('Success');
    expect(await handler(source, [], { respond: async (n) => n * 2 })(21)).toBe(42);
  });
});
