import { variantDecode, variantEncode } from 'parquet-typescript/internal';
import { invalid } from './errors.js';
import { vectorBytes } from './schema.js';
import type { HudiField, HudiType, HudiVector } from './schema.js';
import type { HudiBlob, Row } from './schema-builder.js';
import { isRecord } from './text.js';
import {
  decimalLimit, floorDiv, formatDate, formatDecimal, parseDate, parseDecimal, same,
} from './values.js';
import type { Convert } from './values.js';

const vectorArrays = { float: Float32Array, double: Float64Array, int8: Int8Array } as const;

function readVector({ dimension, element }: HudiVector): Convert {
  return (value) => {
    const bytes = value as Uint8Array;
    const copy = new Uint8Array(bytes).buffer;
    return new vectorArrays[element](copy, 0, dimension);
  };
}

function readBlob(value: unknown, copy: boolean): HudiBlob {
  const { data, reference } = value as { data: Uint8Array | null; reference: Record<string, unknown> | null };
  return {
    data: copy && data ? new Uint8Array(data) : data,
    reference: reference && {
      path: reference.external_path as string, offset: reference.offset as bigint | null, length: reference.length as bigint | null,
      managed: reference.managed as boolean,
    },
  };
}

/** @internal Turns internal values of a type into those that rows show. Never sees null. */
export function valueReader(type: HudiType, copy = false): Convert {
  if (typeof type === 'string') {
    switch (type) {
      case 'date': return (value) => formatDate(value as number);
      case 'timestamp_millis': case 'timestamp_ntz_millis': return (value) => (value as bigint) * 1000n;
      case 'time_millis': return (value) => BigInt(value as number) * 1000n;
      case 'variant': return (value) => variantDecode.decodeVariant(value as { metadata: Uint8Array; value: Uint8Array });
      case 'binary': return copy ? copyBytes : same;
      case 'blob': return (value) => readBlob(value, copy);
      default: return same;
    }
  }
  switch (type.type) {
    case 'decimal': return (value) => formatDecimal(value as bigint, type.scale);
    case 'fixed': return copy ? copyBytes : same;
    case 'vector': return readVector(type);
    case 'array': {
      const read = valueReader(type.element, copy);
      return !copy && read === same ? same : (value) => (value as unknown[]).map((item) => item === null ? null : read(item));
    }
    case 'map': {
      const read = valueReader(type.value, copy);
      return !copy && read === same ? same
        : (value) => new Map([...value as Map<string, unknown>].map(([key, item]) => [key, item === null ? null : read(item)]));
    }
    case 'struct': {
      const steps = type.fields.map(({ name, type: own }) => [name, valueReader(own, copy)] as const);
      return (value) => {
        const result: Row = {};
        for (const [name, read] of steps) {
          const item = (value as Row)[name];
          setValue(result, name, item === null || item === undefined ? null : read(item));
        }
        return result;
      };
    }
    default: return same;
  }
}

/** Assigning `__proto__` would change the object instead of adding a value. */
function setValue(row: Row, name: string, value: unknown): void {
  if (name === '__proto__') {Object.defineProperty(row, name, { value, enumerable: true, configurable: true, writable: true });}
  else {row[name] = value;}
}

/** @internal Give callbacks their own nested values so edits stay separate from the stored columns. */
export function rowBuilder(fields: readonly HudiField[], { copy = false } = {}): (columns: readonly ArrayLike<unknown>[], row: number) => Row {
  const steps = fields.map(({ name, type }) => ({ name, read: valueReader(type, copy) }));
  return (columns, row) => {
    const result: Row = {};
    for (let index = 0; index < steps.length; index++) {
      const { name, read } = steps[index] as (typeof steps)[number];
      const value = (columns[index] as ArrayLike<unknown>)[row];
      setValue(result, name, value === null || value === undefined ? null : read === same ? value : read(value));
    }
    return result;
  };
}

const timestampPattern = /^([+-]?\d{4,6}-\d{2}-\d{2})(?:[T ](\d{2}):(\d{2})(?::(\d{2})(?:[.,](\d{1,9}))?)?)?\s*(Z|[+-]\d{2}(?::?\d{2})?)?$/iu;
const dayMicros = 86_400_000_000n;

function clockMicros(hour: string, minute: string, second: string, fraction: string): bigint | undefined {
  if (Number(hour) > 23 || Number(minute) > 59 || Number(second) > 59) {return undefined;}
  return BigInt(Number(hour) * 3600 + Number(minute) * 60 + Number(second)) * 1_000_000n + BigInt(fraction.slice(0, 6).padEnd(6, '0'));
}

/** @internal Microseconds since 1970. A text without a zone counts as UTC. */
export function parseTimestamp(text: string): bigint {
  const match = timestampPattern.exec(text.trim());
  const [, day = '', hour = '00', minute = '00', second = '00', fraction = '', zone = 'Z'] = match ?? [];
  const clock = match && clockMicros(hour, minute, second, fraction);
  if (clock === undefined || clock === null) {throw invalid(`Not a timestamp: ${JSON.stringify(text)}`);}
  let offset = 0;
  if (zone.toUpperCase() !== 'Z') {
    const digits = zone.slice(1).replace(':', '').padEnd(4, '0');
    offset = (Number(digits.slice(0, 2)) * 60 + Number(digits.slice(2))) * (zone.startsWith('-') ? -1 : 1);
  }
  return BigInt(parseDate(day)) * dayMicros + clock - BigInt(offset) * 60_000_000n;
}

function parseClock(text: string): bigint {
  const match = /^(\d{2}):(\d{2})(?::(\d{2})(?:\.(\d{1,9}))?)?$/u.exec(text.trim());
  const micros = match && clockMicros(match[1] ?? '', match[2] ?? '', match[3] ?? '00', match[4] ?? '');
  if (micros === undefined || micros === null) {throw invalid(`Not a time of day: ${JSON.stringify(text)}`);}
  return micros;
}

type Take = (value: unknown) => unknown;

const int64 = (value: bigint): boolean => BigInt.asIntN(64, value) === value;

function takeTimestamp(zoned: boolean, millis: boolean, wrong: (value: unknown) => Error): Take {
  return (value) => {
    let micros: bigint;
    if (typeof value === 'bigint') {micros = value;}
    else if (typeof value === 'string') {micros = parseTimestamp(value);}
    else if (zoned && value instanceof Date && !Number.isNaN(value.getTime())) {micros = BigInt(value.getTime()) * 1000n;}
    else {throw wrong(value);}
    if (!int64(micros)) {throw wrong(value);}
    return millis ? floorDiv(micros, 1000n) : micros;
  };
}

function takeVector(type: HudiVector, wrong: (value: unknown) => Error): Take {
  const { dimension, element } = type;
  return (value) => {
    if (typeof value !== 'object' || value === null || (value as ArrayLike<number>).length !== dimension) {throw wrong(value);}
    const numbers = new vectorArrays[element](dimension);
    for (let index = 0; index < dimension; index++) {
      const number = (value as ArrayLike<unknown>)[index];
      if (typeof number !== 'number' || element === 'int8' && (!Number.isInteger(number) || number < -128 || number > 127)) {throw wrong(number);}
      numbers[index] = number;
    }
    return new Uint8Array(numbers.buffer, 0, vectorBytes(type));
  };
}

function copyBytes(value: unknown): Uint8Array {
  return new Uint8Array(value as Uint8Array);
}

// UTF-8 encoding replaces lone surrogate halves with U+FFFD, which can merge distinct keys.
// In Unicode mode a valid pair is a single code point outside the surrogate range.
function text(value: unknown): value is string {
  return typeof value === 'string' && !/[\ud800-\udfff]/u.test(value);
}

function takeBlob(wrong: (value: unknown) => Error): Take {
  return (value) => {
    if (value instanceof Uint8Array) {return { type: 'INLINE', data: copyBytes(value), reference: null };}
    if (!isRecord(value)) {throw wrong(value);}
    const { data = null, reference = null } = value;
    if (data instanceof Uint8Array && reference === null) {return { type: 'INLINE', data: copyBytes(data), reference: null };}
    if (data !== null || !isRecord(reference) || !text(reference.path)) {throw wrong(value);}
    const { path, offset = null, length = null, managed = false } = reference;
    if (offset !== null && typeof offset !== 'bigint' || length !== null && typeof length !== 'bigint') {throw wrong(value);}
    return { type: 'OUT_OF_LINE', data: null, reference: { external_path: path, offset, length, managed: managed === true } };
  };
}

const uuidPattern = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/iu;

function show(value: unknown): string {
  if (typeof value === 'string') {return JSON.stringify(value.length > 60 ? `${value.slice(0, 57)}...` : value);}
  if (typeof value === 'bigint') {return `${value}n`;}
  if (value instanceof Date) {return 'an invalid Date';}
  if (typeof value === 'object' && value !== null) {return Array.isArray(value) ? 'an array' : `a ${value.constructor?.name ?? 'object'}`;}
  return String(value);
}

/** @internal Checks a value from the outside and turns it into its internal form. */
export function valueWriter({ name, type, nullable }: Pick<HudiField, 'name' | 'type' | 'nullable'>): Take {
  const take = typeWriter(type, name);
  return (value) => {
    if (value !== null && value !== undefined) {return take(value);}
    if (!nullable) {throw invalid(`Column ${name} is required but has no value`);}
    return null;
  };
}

function typeWriter(type: HudiType, path: string): Take {
  const expected = (what: string) => (value: unknown): Error => invalid(`Column ${path} takes ${what}, not ${show(value)}`);
  const check = (what: string, test: (value: unknown) => boolean): Take => {
    const wrong = expected(what);
    return (value) => {
      if (!test(value)) {throw wrong(value);}
      return value;
    };
  };
  if (typeof type === 'string') {
    switch (type) {
      case 'string': return check('well-formed Unicode text', text);
      case 'uuid': return check('a UUID', (value) => typeof value === 'string' && uuidPattern.test(value));
      case 'boolean': return check('true or false', (value) => typeof value === 'boolean');
      case 'binary': {
        const take = check('a Uint8Array', (value) => value instanceof Uint8Array);
        return (value) => copyBytes(take(value));
      }
      case 'double': return check('a number', (value) => typeof value === 'number');
      case 'float': {
        const number = check('a number', (value) => typeof value === 'number');
        return (value) => Math.fround(number(value) as number);
      }
      case 'int': {
        const wrong = expected('a whole number of 32 bits');
        return (value) => {
          const number = typeof value === 'bigint' ? Number(value) : value;
          if (typeof number !== 'number' || (number | 0) !== number) {throw wrong(value);}
          return number | 0;
        };
      }
      case 'long': {
        const wrong = expected('a bigint or a whole number of 64 bits');
        return (value) => {
          if (typeof value === 'number' && Number.isSafeInteger(value)) {return BigInt(value);}
          if (typeof value !== 'bigint' || !int64(value)) {throw wrong(value);}
          return value;
        };
      }
      case 'date': {
        const wrong = expected('a date such as "2025-01-31"');
        return (value) => {
          if (value instanceof Date && !Number.isNaN(value.getTime())) {return Math.floor(value.getTime() / 86_400_000);}
          if (typeof value !== 'string') {throw wrong(value);}
          return parseDate(value);
        };
      }
      case 'timestamp': case 'timestamp_millis':
        return takeTimestamp(true, type === 'timestamp_millis', expected('a Date, an ISO text or microseconds in a bigint'));
      case 'timestamp_ntz': case 'timestamp_ntz_millis':
        return takeTimestamp(false, type === 'timestamp_ntz_millis', expected('an ISO text or microseconds in a bigint'));
      case 'time_millis': case 'time_micros': {
        const wrong = expected('a time such as "13:45:00" or microseconds in a bigint');
        return (value) => {
          const micros = typeof value === 'string' ? parseClock(value) : value;
          if (typeof micros !== 'bigint' || micros < 0n || micros >= dayMicros) {throw wrong(value);}
          return type === 'time_millis' ? Number(micros / 1000n) : micros;
        };
      }
      case 'variant': return (value) => variantEncode.encodeVariant(value as Parameters<typeof variantEncode.encodeVariant>[0]);
      case 'blob': return takeBlob(expected('a Uint8Array or a blob object'));
      case 'null': return check('null', () => false);
    }
  }
  switch (type.type) {
    case 'decimal': {
      const wrong = expected(`a decimal with up to ${type.precision} digits`);
      const limit = decimalLimit(type.precision);
      return (value) => {
        if (typeof value !== 'string' && typeof value !== 'bigint' && !(typeof value === 'number' && Number.isFinite(value))) {throw wrong(value);}
        const unscaled = parseDecimal(String(value), type.scale);
        if (unscaled >= limit || unscaled <= -limit) {throw wrong(value);}
        return unscaled;
      };
    }
    case 'fixed': {
      const take = check(`${type.size} bytes`, (value) => value instanceof Uint8Array && value.length === type.size);
      return (value) => copyBytes(take(value));
    }
    case 'enum': return check(`one of ${type.symbols.join(', ')}`, (value) => type.symbols.includes(value as string));
    case 'vector': return takeVector(type, expected(`${type.dimension} numbers`));
    case 'array': {
      const item = valueWriter({ name: `${path}[]`, type: type.element, nullable: type.elementNullable });
      const wrong = expected('an array');
      return (value) => {
        if (!Array.isArray(value)) {throw wrong(value);}
        return Array.from(value as unknown[], item);
      };
    }
    case 'map': {
      const item = valueWriter({ name: `${path}{}`, type: type.value, nullable: type.valueNullable });
      const wrong = expected('a Map or an object');
      return (value) => {
        const entries: Iterable<[unknown, unknown]> = value instanceof Map ? value as Map<unknown, unknown> : isRecord(value) ? Object.entries(value) : [];
        if (!(value instanceof Map) && !isRecord(value)) {throw wrong(value);}
        const result = new Map<string, unknown>();
        for (const [key, own] of entries) {
          if (!text(key)) {throw invalid(`Column ${path} takes well-formed Unicode map keys`);}
          result.set(key, item(own));
        }
        return result;
      };
    }
    case 'struct': {
      const take = recordWriter(type.fields, path);
      return (value) => {
        const values = take(value);
        return Object.fromEntries(type.fields.map(({ name }, index) => [name, values[index]]));
      };
    }
  }
}

function recordWriter(fields: readonly HudiField[], path: string): (row: unknown) => unknown[] {
  const prefix = path === '' ? '' : `${path}.`;
  const steps = fields.map((field) => ({ key: field.name, take: valueWriter({ ...field, name: prefix + field.name }) }));
  const known = new Set(fields.map(({ name }) => name));
  return (row) => {
    if (!isRecord(row)) {throw invalid(`${path === '' ? 'A row' : `Column ${path}`} takes an object, not ${show(row)}`);}
    for (const key in row) {
      if (!known.has(key) && Object.hasOwn(row, key)) {throw invalid(`The table has no column ${JSON.stringify(prefix + key)}`);}
    }
    return steps.map(({ key, take }) => take(Object.hasOwn(row, key) ? row[key] : undefined));
  };
}

/** @internal Checks rows from the outside and turns each into a list of internal values, one per column. */
export function rowReader(fields: readonly HudiField[]): (row: unknown) => unknown[] {
  return recordWriter(fields, '');
}

