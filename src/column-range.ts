import type { ColumnStats, StatValue } from './metadata-record.js';
import type { ValueRange } from './predicate.js';
import { kindOf, sameType } from './schema.js';
import type { HudiType } from './schema.js';
import { converter, decodeUnscaled, rescale, same } from './values.js';
import type { Convert } from './values.js';

const widened = new Set([
  'int long', 'decimal decimal', 'timestamp_millis timestamp', 'timestamp timestamp_millis',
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

function statDecimal({ type, value }: StatValue, { valueType }: ColumnStats, scale: number): bigint | undefined {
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
  if (typeof type === 'object' && type.type === 'decimal') {return statDecimal(value, stats, type.scale);}
  const from = storedType(value, stats);
  const convert = from && boundConverter(from, type);
  if (!convert || typeof value.value === 'string' && surrogate.test(value.value)) {return undefined;}
  return convert(value.value);
}

/** @internal What the statistics index says about a column of the type. Undefined when that is nothing. */
export function statsRange(stats: ColumnStats, type: HudiType): ValueRange | undefined {
  const { min, max, nulls, values } = stats;
  if (!min && !max) {return nulls > 0 && nulls >= values ? { nulls: true, values: false } : undefined;}
  if (!min || !max) {return undefined;}
  const [low, high] = [statValue(min, stats, type), statValue(max, stats, type)];
  return low === undefined || high === undefined ? undefined : { min: low, max: high, nulls: nulls > 0, values: true };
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
    nulls, values: true, mightHave: first && second && ((value) => first(value) || second(value)),
  };
}
