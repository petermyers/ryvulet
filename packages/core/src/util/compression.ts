import { gunzipSync, gzipSync } from 'node:zlib';

/** Marks a value that `compress` replaced with its gzipped JSON. */
export const COMPRESSION_PREFIX = 'COMPRESSED';

/** When {@link compress} compresses a value. */
export interface CompressionOptions {
  /** Values whose JSON is larger than this many bytes are compressed (default 10 KiB). */
  compressionThreshold?: number;
  /** Keys never to compress. */
  compressionIgnore?: readonly string[];
}

/**
 * A `JSON.stringify` replacer that gzips large values into `COMPRESSED<base64>` strings,
 * the format `decompress` (and aws-lambda-stream) reads back.
 */
export function compress(options: CompressionOptions = {}): (key: string, value: unknown) => unknown {
  const threshold = options.compressionThreshold ?? 1024 * 10;
  const ignore = options.compressionIgnore ?? [];
  return function replacer(this: unknown, key: string, value: unknown): unknown {
    if (key === '' || ignore.includes(key) || Array.isArray(this)) return value;
    if (typeof value === 'string' && value.startsWith(COMPRESSION_PREFIX)) return value;
    const json = JSON.stringify(value);
    if (json === undefined || Buffer.byteLength(json) <= threshold) return value;
    return COMPRESSION_PREFIX + gzipSync(json).toString('base64');
  };
}

/** A `JSON.parse` reviver undoing `compress` (also nested compression). */
export function decompress(key: string, value: unknown): unknown {
  if (typeof value === 'string' && value.startsWith(COMPRESSION_PREFIX)) {
    const json = gunzipSync(Buffer.from(value.slice(COMPRESSION_PREFIX.length), 'base64')).toString();
    return decompress(key, JSON.parse(json));
  }
  return value;
}
