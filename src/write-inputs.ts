import { variantScalar } from 'parquet-typescript/internal';
import { requireSynchronous } from './callbacks.js';
import { invalid } from './errors.js';

// structuredClone retains shared buffers and copies an ordinary view's entire
// backing allocation. Keys and patches need just the visible elements.
function copyValue(value: unknown, copies: Map<object, unknown>): unknown {
  if (typeof value === 'function' || typeof value === 'symbol') {throw invalid('Expected a copyable write input');}
  if (value === null || typeof value !== 'object') {return value;}
  if (copies.has(value)) {return copies.get(value);}
  if (value instanceof Date) {return new Date(value);}
  if (value instanceof Uint8Array) {return new Uint8Array(value);}
  if (ArrayBuffer.isView(value) && 'slice' in value && typeof value.slice === 'function') {return value.slice();}
  if (Array.isArray(value)) {
    const result: unknown[] = new Array(value.length);
    copies.set(value, result);
    for (let i = 0; i < value.length; i++) {
      if (Object.hasOwn(value, i)) {result[i] = copyValue(value[i], copies);}
    }
    return result;
  }
  if (value instanceof Map) {
    const result = new Map<unknown, unknown>();
    copies.set(value, result);
    for (const [key, item] of value) {
      result.set(copyValue(key, copies), copyValue(item, copies));
    }
    return result;
  }
  // Parquet freezes its typed scalars and identifies them with a private symbol.
  if (variantScalar.isVariantScalar(value)) {return value;}
  requireSynchronous(value, 'Write input');
  if (Object.prototype.toString.call(value) !== '[object Object]') {return structuredClone(value);}
  const record: Record<string, unknown> = Object.create(null);
  copies.set(value, record);
  for (const [key, item] of Object.entries(value)) {record[key] = copyValue(item, copies);}
  return record;
}

/** @internal Capture object inputs before a writer can wait for its lock. */
export function capture<T>(input: T): T {
  if (input === null || typeof input !== 'object') {return input;}
  try {return copyValue(input, new Map()) as T;} catch (error) {throw invalid('Expected a copyable write input', error);}
}

/** @internal An iterator may reuse one object for every partition. */
export function capturePartitions(partitions: Iterable<string | object>): (string | object)[] {
  if (typeof partitions === 'string') {return [partitions];}
  if (typeof partitions?.[Symbol.iterator] !== 'function') {throw invalid('Expected a list of partitions');}
  return Array.from(partitions, capture);
}
