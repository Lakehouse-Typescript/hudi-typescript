import type { ColumnStats, StatValue } from './metadata-record.js';
import type { ColumnSummary } from './parquet-write.js';
import type { ValueRange } from './predicate.js';
import { kindOf, sameType } from './schema.js';
import type { HudiDecimal, HudiType } from './schema.js';
import { converter, decimalLimit, decodeUnscaled, parseDate, rescale, same } from './values.js';
import type { Convert } from './values.js';

/** Changes of a type that keep the order of its values. */
const widened = new Set([
  'int long', 'int float', 'int double', 'int decimal', 'long float', 'long double', 'long decimal', 'float double', 'decimal decimal', 'string binary', 'timestamp_millis timestamp', 'timestamp timestamp_millis',
  'timestamp_ntz_millis timestamp_ntz', 'timestamp_ntz timestamp_ntz_millis',
]);

/** @internal Converts bounds of a file's column to the type the table gives it. Undefined where their order could change. */
export function boundConverter(from: HudiType, to: HudiType): Convert | undefined {
  if (sameType(from, to)) {return same;}
  return kindOf(from) === kindOf(to) || widened.has(`${kindOf(from)} ${kindOf(to)}`) ? converter(from, to) : undefined;
}

/** Positions in Java's `ValueType`, and the types they stand for. */
const storedTypes: ReadonlyMap<number, HudiType> = new Map<number, HudiType>([
  [12, 'date'], [13, 'time_millis'], [14, 'time_micros'], [15, 'timestamp_millis'], [16, 'timestamp'],
  [18, 'timestamp_ntz_millis'], [19, 'timestamp_ntz'],
]);
const decimalType = 10;
/** The scale of decimals before table version 9. */
const oldDecimalScale = 15;

function storedType({ type }: StatValue, { valueType }: ColumnStats): HudiType | undefined {
  switch (type) {
    case 'boolean': case 'float': case 'double': case 'string': case 'date': return type;
    // Without the position in `ValueType` a number may just as well be a date or a timestamp.
    case 'int': case 'long':
      return valueType && valueType.ordinal !== 3 && valueType.ordinal !== 4 ? storedTypes.get(valueType.ordinal) : type;
    default: return undefined;
  }
}

function statDecimal(stat: StatValue, stats: ColumnStats, to: HudiDecimal): bigint | undefined {
  const { type, value } = stat;
  const { valueType } = stats;
  const { scale } = to;
  const whole = type === 'int' || type === 'long' ? storedType(stat, stats) : undefined;
  if (whole) {return boundConverter(whole, to)?.(value) as bigint | undefined;}
  if (!(value instanceof Uint8Array) || type !== 'decimal' && valueType?.ordinal !== decimalType) {return undefined;}
  const from = type === 'decimal' ? oldDecimalScale : Number(valueType?.info?.split(',')[1] ?? Number.NaN);
  if (!Number.isInteger(from)) {return undefined;}
  const exact = decodeUnscaled(value);
  const scaled = rescale(exact, from, scale);
  return scaled !== exact && rescale(scaled, scale, from) !== exact ? undefined : scaled;
}

// Java orders texts by their UTF-16 units, which is the order of their bytes up to here.
const surrogate = /[\ud800-\uffff]/u;

function statValue(value: StatValue, stats: ColumnStats, type: HudiType): unknown {
  if (typeof type === 'object' && type.type === 'decimal') {return statDecimal(value, stats, type);}
  const from = storedType(value, stats);
  const convert = from && boundConverter(from, type);
  if (!convert || typeof value.value === 'string' && surrogate.test(value.value)) {return undefined;}
  return convert(value.value);
}

// The statistics of hudi-rs leave out NaN, and it names all of its files like this.
const rustFile = /_\d+-0-0(?:[_.]|$)/u;

/** @internal What the statistics index says about a column of the type. Undefined when that is nothing. */
export function statsRange(stats: ColumnStats, type: HudiType): ValueRange | undefined {
  const { min, max, nulls, values } = stats;
  if (!min && !max) {return nulls > 0 && nulls >= values ? { nulls: true, values: false } : undefined;}
  if (!min || !max) {return undefined;}
  const [low, high] = [statValue(min, stats, type), statValue(max, stats, type)];
  if (low === undefined || high === undefined) {return undefined;}
  return { min: low, max: high, nulls: nulls > 0, values: true, heedsNaN: max.type !== 'float' && max.type !== 'double' || !rustFile.test(stats.file) };
}

/** @internal The range of the values in either of two ranges. */
export function joinRanges(left: ValueRange, right: ValueRange, compare: (left: unknown, right: unknown) => number): ValueRange {
  const nulls = left.nulls || right.nulls;
  const [first, second] = [left.mightHave, right.mightHave];
  if (!left.values) {return { ...right, nulls };}
  if (!right.values) {return { ...left, nulls };}
  return {
    min: left.min === undefined || right.min === undefined ? undefined : compare(left.min, right.min) <= 0 ? left.min : right.min,
    max: left.max === undefined || right.max === undefined ? undefined : compare(left.max, right.max) >= 0 ? left.max : right.max,
    nulls, values: true, heedsNaN: left.heedsNaN && right.heedsNaN, mightHave: first && second && ((value) => first(value) || second(value)),
  };
}

const lastText = '\u{10ffff}'.repeat(4);

/** Bounds that no value of a type is out of. Undefined for types without an order. */
function widestBounds(type: HudiType): readonly [min: unknown, max: unknown] | undefined {
  if (typeof type === 'object' && type.type === 'decimal') {
    const limit = decimalLimit(type.precision) - 1n;
    return [-limit, limit];
  }
  const [first, last] = [parseDate('0001-01-01'), parseDate('9999-12-31')];
  const times = (unit: bigint): readonly [bigint, bigint] => [BigInt(first) * unit, BigInt(last) * unit];
  switch (kindOf(type)) {
    case 'boolean': return [false, true];
    case 'int': case 'time_millis': return [-(2 ** 31), 2 ** 31 - 1];
    case 'long': case 'time_micros': return [-(2n ** 63n), 2n ** 63n - 1n];
    case 'float': case 'double': return [-Infinity, Number.NaN];
    case 'string': case 'uuid': case 'enum': return ['', lastText];
    case 'date': return [first, last];
    case 'timestamp': case 'timestamp_ntz': return times(86_400_000_000n);
    case 'timestamp_millis': case 'timestamp_ntz_millis': return times(86_400_000n);
    case 'binary': case 'fixed': return [new Uint8Array(), new Uint8Array(16).fill(255)];
    default: return undefined;
  }
}

/** @internal A summary for a column of which nothing is known: no filter can tell that it does not match. */
export function unknownSummary(type: HudiType): ColumnSummary | undefined {
  const bounds = widestBounds(type);
  return bounds && { min: bounds[0], max: bounds[1], values: 2, nulls: 1, bytes: 0, uncompressedBytes: 0 };
}

/** @internal What a column's summary is after a change of its type. The bounds get wider where the order of the values changes. */
export function changedSummary(summary: ColumnSummary, from: HudiType, to: HudiType): ColumnSummary | undefined {
  const { min, max } = summary;
  if (min === undefined && max === undefined || sameType(from, to)) {return summary;}
  const convert = min === undefined || max === undefined ? undefined : boundConverter(from, to);
  if (convert) {return { ...summary, min: convert(min), max: convert(max) };}
  const bounds = kindOf(to) === 'string' && kindOf(from) !== 'binary' ? printedBounds : widestBounds(to);
  return bounds && { ...summary, min: bounds[0], max: bounds[1] };
}

/** Before and after the text of any number, date or boolean: they start with a sign, a digit, or a letter. */
const printedBounds: readonly [string, string] = ['+', 'u'];
