/**
 * A copy of `uow` that is safe to log or publish in a fault event: fields listed in the
 * event's encryption metadata (`event.eem.fields`) are redacted, buffers and typed arrays
 * are summarized, and circular references are cut. `record` is kept untouched, so the
 * original input can be resubmitted.
 */
export function trimAndRedact(uow: object): Record<string, unknown> {
  const u = uow as { batch?: object[] } & Record<string, unknown>;
  const items = (u.batch ?? [u]) as Array<Record<string, unknown>>;
  const redacted = new Set(items.flatMap((item) => eemFields(item['undecryptedEvent'] ?? item['event'])));

  const trim = (item: Record<string, unknown>) => {
    const { pipeline, record, event, undecryptedEvent, decryptResponse: _d, encryptResponse: _e, ...rest } = item;
    return { pipeline, record, ...(sanitize({ event: undecryptedEvent ?? event, ...rest }, redacted) as object) };
  };
  if (!u.batch) return trim(u);
  const { batch, ...rest } = u;
  return { batch: (batch as Array<Record<string, unknown>>).map(trim), ...(sanitize(rest, redacted) as object) };
}

function eemFields(event: unknown): string[] {
  const eem = (event as { eem?: { fields?: unknown } } | undefined)?.eem;
  return Array.isArray(eem?.fields) ? eem.fields.filter((f): f is string => typeof f === 'string') : [];
}

function sanitize(value: unknown, redacted: ReadonlySet<string>, seen = new WeakSet<object>()): unknown {
  if (typeof value !== 'object' || value === null) return value;
  if (Buffer.isBuffer(value)) return `[BUFFER: ${value.length}]`;
  if (ArrayBuffer.isView(value)) return `[TYPED_ARRAY: ${value.byteLength}]`;
  if (seen.has(value)) return '[CIRCULAR]';
  seen.add(value);
  if (Array.isArray(value)) return value.map((v) => sanitize(v, redacted, seen));
  const out: Record<string, unknown> = {};
  for (const [key, v] of Object.entries(value)) {
    out[key] = redacted.has(key) ? '[REDACTED]' : sanitize(v, redacted, seen);
  }
  return out;
}
