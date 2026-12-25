import { corrupt, HudiError, invalid } from './errors.js';
import { blobStruct, decimalWidth, describeType, kindOf, sameType, storedField } from './schema.js';
import type { HudiStruct, HudiType } from './schema.js';
import { decodeUtf8, encodeUtf8, isRecord } from './text.js';

/*
 * Values inside the package have one form per type, whatever file they came from:
 *   boolean                                    boolean
 *   int, date (days), time_millis              number
 *   long, timestamps, time_micros              bigint in the unit of the type
 *   float, double                              number
 *   decimal                                    unscaled bigint
 *   string, uuid, enum                         string
 *   binary, fixed, vector                      Uint8Array
 *   variant                                    { metadata, value } with Uint8Arrays
 *   array, map, struct                         Array, Map, object
 * and null for a missing value. The public API turns them into friendlier ones.
 */

/** @internal Big-endian two's complement, as Parquet and Avro store decimals. */
export function decodeUnscaled(bytes: Uint8Array): bigint {
  const { length } = bytes;
  if (length === 0) {return 0n;}
  if (length <= 6) {
    let number = (bytes[0] as number) << 24 >> 24;
    for (let index = 1; index < length; index++) {number = number * 256 + (bytes[index] as number);}
    return BigInt(number);
  }
  let value = 0n;
  let index = 0;
  const view = new DataView(bytes.buffer, bytes.byteOffset, length);
  const head = length % 8;
  for (; index < head; index++) {value = value << 8n | BigInt(bytes[index] as number);}
  for (; index < length; index += 8) {value = value << 64n | view.getBigUint64(index);}
  return BigInt.asIntN(length * 8, value);
}

/** @internal Writes a decimal at a fixed width. */
export function encodeUnscaled(value: bigint, size: number): Uint8Array {
  const bytes = new Uint8Array(size);
  let rest = BigInt.asUintN(size * 8, value);
  if (BigInt.asIntN(size * 8, rest) !== value) {throw invalid(`A decimal does not fit into ${size} bytes`);}
  for (let index = size - 1; index >= 0 && rest !== 0n; index--) {
    bytes[index] = Number(rest & 0xffn);
    rest >>= 8n;
  }
  return bytes;
}

/** @internal Writes a decimal in the fewest bytes, as Java's `BigInteger.toByteArray`. */
export function encodeUnscaledMinimal(value: bigint): Uint8Array {
  let size = 1;
  while (BigInt.asIntN(size * 8, value) !== value) {size++;}
  return encodeUnscaled(value, size);
}

/** @internal */
export function formatDecimal(unscaled: bigint, scale: number): string {
  if (scale === 0) {return unscaled.toString();}
  const digits = (unscaled < 0n ? -unscaled : unscaled).toString().padStart(scale + 1, '0');
  return `${unscaled < 0n ? '-' : ''}${digits.slice(0, -scale)}.${digits.slice(-scale)}`;
}

const decimalPattern = /^\s*([+-]?)(\d*)(?:\.(\d*))?(?:[eE]([+-]?\d+))?\s*$/u;

/** @internal Parses decimal text into an unscaled value, rounding half up when `round` is set. */
export function parseDecimal(text: string, scale: number, round = false): bigint {
  const match = decimalPattern.exec(text);
  if (!match || !(match[2] || match[3])) {throw invalid(`Not a decimal: ${JSON.stringify(text)}`);}
  const fraction = match[3] ?? '';
  const shift = scale + Number(match[4] ?? 0) - fraction.length;
  let value = BigInt(`${match[2] ?? ''}${fraction}`);
  if (Math.abs(shift) > 1000) {throw invalid(`Decimal out of range: ${text}`);}
  if (shift >= 0) {
    value *= 10n ** BigInt(shift);
  } else {
    const divisor = 10n ** BigInt(-shift);
    const rest = value % divisor;
    if (rest !== 0n && !round) {throw invalid(`The decimal ${text} has more than ${scale} fractional digits`);}
    value = value / divisor + (rest * 2n >= divisor ? 1n : 0n);
  }
  return match[1] === '-' ? -value : value;
}

/** @internal Changes the scale of an unscaled value, rounding half up when digits go away. */
export function rescale(value: bigint, from: number, to: number): bigint {
  if (to >= from) {return value * 10n ** BigInt(to - from);}
  const divisor = 10n ** BigInt(from - to);
  const magnitude = value < 0n ? -value : value;
  const rounded = magnitude / divisor + (magnitude % divisor * 2n >= divisor ? 1n : 0n);
  return value < 0n ? -rounded : rounded;
}

/** @internal The shortest decimal text that reads back as the same 32-bit float. */
export function shortestFloat(value: number): string {
  if (!Number.isFinite(value)) {return String(value);}
  for (let digits = 1; digits < 10; digits++) {
    const text = value.toPrecision(digits);
    if (Math.fround(Number(text)) === value) {return String(Number(text));}
  }
  return String(value);
}

/** @internal Text of a floating point number as Java prints it, such as `1.0` and `1.0E10`. */
export function javaNumber(value: number, float = false): string {
  if (Number.isNaN(value)) {return 'NaN';}
  if (!Number.isFinite(value)) {return value > 0 ? 'Infinity' : '-Infinity';}
  if (value === 0) {return Object.is(value, -0) ? '-0.0' : '0.0';}
  const magnitude = Math.abs(value);
  const shortest = float ? Number(shortestFloat(magnitude)) : magnitude;
  const sign = value < 0 ? '-' : '';
  if (magnitude >= 1e-3 && magnitude < 1e7) {
    const text = shortest.toString();
    return sign + (text.includes('.') ? text : `${text}.0`);
  }
  const [mantissa = '', exponent = '0'] = shortest.toExponential().split('e');
  return `${sign}${mantissa.includes('.') ? mantissa : `${mantissa}.0`}E${Number(exponent)}`;
}

const dayMillis = 86_400_000;

/** @internal */
export function formatDate(days: number): string {
  const date = new Date(days * dayMillis);
  if (Number.isNaN(date.getTime())) {throw new HudiError('CORRUPT_DATA', `Date out of range: ${days}`);}
  // JavaScript gives years beyond 9999 six digits, Java only as many as they need.
  return date.toISOString().replace(/T.*$/u, '').replace(/^([+-])0{1,2}(?=\d{4})/u, '$1');
}

const datePattern = /^([+-]?\d{4,6})-(\d{2})-(\d{2})$/u;

/** @internal */
export function parseDate(text: string): number {
  const match = datePattern.exec(text);
  const [year, month, day] = [Number(match?.[1]), Number(match?.[2]), Number(match?.[3])];
  const date = new Date(0);
  if (match) {date.setUTCFullYear(year, month - 1, day);}
  if (!match || date.getUTCMonth() !== month - 1 || date.getUTCDate() !== day) {throw invalid(`Not a date: ${JSON.stringify(text)}`);}
  return Math.round(date.getTime() / dayMillis);
}

/** @internal Rounds toward negative infinity, so times before 1970 stay in their own unit. */
export function floorDiv(value: bigint, divisor: bigint): bigint {
  const quotient = value / divisor;
  return value % divisor < 0n ? quotient - 1n : quotient;
}

/** @internal */
export type Convert = (value: unknown) => unknown;

/** @internal Marks a conversion that changes nothing. */
export const same: Convert = (value) => value;

const integers = new Set(['int', 'long', 'float', 'double']);
const texts = new Set(['string', 'enum', 'uuid']);
const byteKinds = new Set(['binary', 'fixed']);
const microsKinds = new Set(['timestamp', 'timestamp_ntz']);
const millisKinds = new Set(['timestamp_millis', 'timestamp_ntz_millis']);

function convertToString(from: HudiType, kind: string): Convert | undefined {
  if (texts.has(kind)) {return same;}
  if (byteKinds.has(kind)) {return (value) => decodeUtf8(value as Uint8Array);}
  if (kind === 'date') {return (value) => formatDate(value as number);}
  if (kind === 'int' || kind === 'long' || kind === 'boolean') {return String;}
  if (kind === 'float' || kind === 'double') {return (value) => javaNumber(value as number, kind === 'float');}
  if (typeof from !== 'string' && from.type === 'decimal') {return (value) => formatDecimal(value as bigint, from.scale);}
  return undefined;
}

function convertToDecimal(from: HudiType, kind: string, scale: number): Convert | undefined {
  if (typeof from !== 'string' && from.type === 'decimal') {
    return from.scale === scale ? same : (value) => rescale(value as bigint, from.scale, scale);
  }
  if (kind === 'int' || kind === 'long') {
    const factor = 10n ** BigInt(scale);
    return (value) => BigInt(value as number | bigint) * factor;
  }
  if (kind === 'float' || kind === 'double') {return (value) => parseDecimal(javaNumber(value as number, kind === 'float'), scale, true);}
  if (kind === 'string') {return (value) => parseDecimal(value as string, scale, true);}
  if (byteKinds.has(kind)) {return (value) => decodeUnscaled(value as Uint8Array);}
  return undefined;
}

function convertPrimitive(from: HudiType, to: HudiType): Convert | undefined {
  const source = kindOf(from);
  const target = kindOf(to);
  if (typeof to !== 'string' && to.type === 'decimal') {return convertToDecimal(from, source, to.scale);}
  if (target === 'string' || target === 'enum' || target === 'uuid') {return convertToString(from, source);}
  if (source === target) {return same;}
  switch (target) {
    case 'long':
      if (source === 'int') {return (value) => BigInt(value as number);}
      return microsKinds.has(source) || millisKinds.has(source) || source === 'time_micros' ? same : undefined;
    case 'int': return source === 'date' || source === 'time_millis' ? same : undefined;
    case 'float': return integers.has(source) && source !== 'double' ? (value) => Math.fround(Number(value)) : undefined;
    case 'double':
      if (source === 'float') {return (value) => Number(shortestFloat(value as number));}
      return integers.has(source) ? Number : undefined;
    case 'date':
      if (source === 'string') {return (value) => parseDate(value as string);}
      return source === 'int' ? same : undefined;
    case 'timestamp': case 'timestamp_ntz':
      if (millisKinds.has(source)) {return (value) => (value as bigint) * 1000n;}
      if (source === 'date') {return (value) => BigInt(value as number) * 86_400_000_000n;}
      return microsKinds.has(source) || source === 'long' ? same : undefined;
    case 'timestamp_millis': case 'timestamp_ntz_millis':
      // Hudi before 1.1 labelled milliseconds as microseconds in files, so where the two disagree the table's type is right.
      return microsKinds.has(source) || millisKinds.has(source) || source === 'long' ? same : undefined;
    case 'time_micros': return source === 'long' ? same : undefined;
    case 'time_millis': return source === 'int' ? same : undefined;
    case 'binary': case 'fixed': case 'vector':
      if (texts.has(source)) {return (value) => encodeUtf8(value as string);}
      return byteKinds.has(source) || source === 'vector' ? same : undefined;
    default: return undefined;
  }
}

function convertStruct(from: HudiStruct, to: HudiStruct): Convert | undefined {
  const fields = to.fields.map((field) => {
    const source = storedField(from, field);
    if (!source) {return { name: field.name, stored: '', convert: undefined, fallback: defaultValue(field.default, field.type) };}
    const convert = converter(source.type, field.type);
    return convert && { name: field.name, stored: source.name, convert, fallback: null };
  });
  if (fields.some((field) => field === undefined)) {return undefined;}
  const steps = fields as { name: string; stored: string; convert: Convert | undefined; fallback: unknown }[];
  const unchanged = from.fields.length === to.fields.length
    && steps.every(({ name, stored, convert }, index) => convert === same && stored === name && from.fields[index]?.name === name);
  if (unchanged) {return same;}
  return (value) => {
    const result: Record<string, unknown> = {};
    for (const { name, stored, convert, fallback } of steps) {
      const item = convert ? (value as Record<string, unknown>)[stored] : fallback;
      result[name] = item === null || item === undefined ? null : convert ? convert(item) : item;
    }
    return result;
  };
}

/** @internal
 * Turns values of one type into another, as far as Hudi's schema evolution allows it. Undefined when it does not.
 * The conversion never sees null.
 */
export function converter(from: HudiType, to: HudiType): Convert | undefined {
  if (from === to || sameType(from, to)) {return same;}
  if (from === 'null') {return () => null;}
  if (typeof from !== 'string' && typeof to !== 'string') {
    if (from.type === 'struct' && to.type === 'struct') {return convertStruct(from, to);}
    if (from.type === 'array' && to.type === 'array') {
      const convert = converter(from.element, to.element);
      if (!convert || convert === same) {return convert;}
      return (value) => (value as unknown[]).map((item) => item === null ? null : convert(item));
    }
    if (from.type === 'map' && to.type === 'map') {
      const convert = converter(from.value, to.value);
      if (!convert || convert === same) {return convert;}
      return (value) => new Map([...value as Map<string, unknown>].map(([key, item]) => [key, item === null ? null : convert(item)]));
    }
  }
  // Spark before 4.0 has no variant type and leaves out its annotation.
  if (to === 'variant' && typeof from !== 'string' && from.type === 'struct'
    && ['metadata', 'value'].every((name) => from.fields.some((field) => field.name === name && field.type === 'binary'))) {
    return (value) => ({ metadata: (value as Record<string, unknown>).metadata, value: (value as Record<string, unknown>).value });
  }
  if (to === 'blob' && typeof from !== 'string' && from.type === 'struct') {return converter(from, blobStruct);}
  return convertPrimitive(from, to);
}

/** @internal */
export function requireConverter(from: HudiType, to: HudiType, column: string): Convert {
  const convert = converter(from, to);
  if (!convert) {throw corrupt(`Column ${column} is stored as ${describeType(from)}, which does not read as ${describeType(to)}`);}
  return convert;
}

/** @internal An Avro field default as an internal value. */
export function defaultValue(json: unknown, type: HudiType): unknown {
  if (json === undefined || json === null) {return null;}
  const kind = kindOf(type);
  if (typeof type !== 'string') {
    switch (type.type) {
      case 'array': return Array.isArray(json) ? json.map((item) => defaultValue(item, type.element)) : [];
      case 'map': return new Map(Object.entries(json).map(([key, item]) => [key, defaultValue(item, type.value)]));
      case 'struct': return Object.fromEntries(type.fields.map((field) => [
        field.name, defaultValue(isRecord(json) && json[field.name] !== undefined ? json[field.name] : field.default, field.type),
      ]));
      case 'enum': return json;
      default: {
        const bytes = Uint8Array.from(String(json), (char) => char.charCodeAt(0));
        return type.type === 'decimal' ? decodeUnscaled(bytes) : bytes;
      }
    }
  }
  if (kind === 'binary') {return Uint8Array.from(String(json), (char) => char.charCodeAt(0));}
  if (kind === 'long' || kind === 'time_micros' || kind.startsWith('timestamp')) {return BigInt(json as number | string);}
  return json;
}

/** @internal The largest unscaled value plus one. */
export function decimalLimit(precision: number): bigint {
  return 10n ** BigInt(precision);
}

/** @internal */
export function storedDecimalSize(type: { readonly precision: number; readonly size?: number }): number {
  return type.size ?? decimalWidth(type.precision);
}

/** @internal Whether two internal values are equal, null included. */
export function sameValue(left: unknown, right: unknown): boolean {
  if (Object.is(left, right) || left === right) {return true;}
  if (left === null || left === undefined) {return right === null || right === undefined;}
  if (typeof left !== 'object' || typeof right !== 'object' || right === null) {return false;}
  if (left instanceof Uint8Array || Array.isArray(left)) {
    const [items, others] = [left as ArrayLike<unknown>, right as ArrayLike<unknown>];
    if (items.length !== others.length) {return false;}
    for (let index = 0; index < items.length; index++) {if (!sameValue(items[index], others[index])) {return false;}}
    return true;
  }
  if (left instanceof Map) {
    return right instanceof Map && left.size === right.size && [...left].every(([key, value]) => right.has(key) && sameValue(value, right.get(key)));
  }
  const entries = Object.entries(left);
  return entries.length === Object.keys(right).length && entries.every(([key, value]) => sameValue(value, (right as Record<string, unknown>)[key]));
}
