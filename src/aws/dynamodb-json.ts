import type { AttributeValue } from './records.ts';

/**
 * A plain value from DynamoDB JSON, as `@aws-sdk/util-dynamodb`'s `unmarshall` does it
 * by default: numbers become numbers, sets become `Set`s, binary stays binary.
 */
export function unmarshallValue(value: AttributeValue): unknown {
  if ('S' in value) return value.S;
  if ('N' in value) return Number(value.N);
  if ('BOOL' in value) return value.BOOL;
  if ('NULL' in value) return null;
  if ('B' in value) return value.B;
  if ('M' in value) return unmarshall(value.M);
  if ('L' in value) return value.L.map(unmarshallValue);
  if ('SS' in value) return new Set(value.SS);
  if ('NS' in value) return new Set(value.NS.map(Number));
  if ('BS' in value) return new Set(value.BS);
  throw new TypeError(`Unknown DynamoDB attribute value: ${JSON.stringify(value)}`);
}

/** A plain object from a DynamoDB item (DynamoDB JSON). */
export function unmarshall(item: Record<string, AttributeValue>): Record<string, unknown> {
  return Object.fromEntries(Object.entries(item).map(([key, value]) => [key, unmarshallValue(value)]));
}

/** DynamoDB JSON for a plain value. `undefined` properties are removed. */
export function marshallValue(value: unknown): AttributeValue {
  if (value === null) return { NULL: true };
  if (typeof value === 'string') return { S: value };
  if (typeof value === 'number' || typeof value === 'bigint') return { N: String(value) };
  if (typeof value === 'boolean') return { BOOL: value };
  if (value instanceof Uint8Array) return { B: value };
  if (Array.isArray(value)) return { L: value.filter((v) => v !== undefined).map(marshallValue) };
  if (value instanceof Set) {
    const items = [...value];
    if (items.every((v) => typeof v === 'string')) return { SS: items };
    if (items.every((v) => typeof v === 'number' || typeof v === 'bigint')) return { NS: items.map(String) };
    if (items.every((v) => v instanceof Uint8Array)) return { BS: items };
    throw new TypeError('A Set must hold only strings, only numbers or only binary values');
  }
  if (typeof value === 'object') return { M: marshall(value as Record<string, unknown>) };
  throw new TypeError(`Cannot marshall a ${typeof value} to DynamoDB JSON`);
}

/** DynamoDB JSON for a plain object. `undefined` properties are removed. */
export function marshall(item: Record<string, unknown>): Record<string, AttributeValue> {
  return Object.fromEntries(
    Object.entries(item)
      .filter(([, value]) => value !== undefined)
      .map(([key, value]) => [key, marshallValue(value)]),
  );
}
