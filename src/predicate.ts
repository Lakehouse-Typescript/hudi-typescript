import { invalid } from './errors.js';
import { parseFilter } from './filter-parser.js';
import { columnPath, comparator, valueAt } from './ordering.js';
import type { ColumnPath, Compare } from './ordering.js';
import type { ColumnVector } from './parquet-read.js';
import { valueWriter } from './row-values.js';
import { describeType, kindOf } from './schema.js';
import type { HudiField, HudiType } from './schema.js';
import type { Row } from './schema-builder.js';
import { rescale } from './values.js';

type Comparison = 'eq' | 'neq' | 'lt' | 'lte' | 'gt' | 'gte';

/** The column names of a row type, for conditions. A dot reaches into a struct: `address.city`. */
type ColumnName<RowType extends object> = Extract<keyof RowType, string> | `${Extract<keyof RowType, string>}.${string}`;

export type ColumnCondition<RowType extends object = Row> = { readonly column: ColumnName<RowType> } & (
  | { readonly op: Comparison; readonly value: unknown }
  | { readonly op: 'in' | 'not-in'; readonly values: readonly unknown[] }
  | { readonly op: 'starts-with' | 'not-starts-with'; readonly value: string }
  /** `%` stands for any text and `_` for one character. */
  | { readonly op: 'like' | 'not-like'; readonly value: string }
  | { readonly op: 'is-null' | 'not-null' | 'is-nan' | 'not-nan' }
);

/** A condition on columns. Comparing with null is neither true nor false, as in SQL. */
export type Predicate<RowType extends object = Row> =
  | { readonly op: 'and' | 'or'; readonly predicates: readonly Predicate<RowType>[] }
  | { readonly op: 'not'; readonly predicate: Predicate<RowType> }
  | ColumnCondition<RowType>;

/**
 * Which rows to take: a condition, a SQL condition such as `city = 'Hanoi' and fare > 10`, or a function of the row.
 * The first two also skip partitions, files and row groups that hold no such row.
 */
export type RowFilter<RowType extends object = Row> = Predicate<RowType> | string | ((row: Readonly<RowType>) => boolean);

type Match = boolean | null;
type Test = (row: number) => Match;

/** @internal What is known about the values of a column in some rows. Values are in their internal form. */
export interface ValueRange {
  readonly min?: unknown;
  readonly max?: unknown;
  readonly nulls: boolean;
  /** False when every value is null. */
  readonly values: boolean;
}

/** @internal Undefined for columns without statistics. */
export type RangeOf = (column: string, type: HudiType) => ValueRange | undefined;

interface Bound {
  bind(columns: readonly ColumnVector[]): Test;
  /** The outcomes that rows with these values can have, as a set of the bits below. */
  outcomes(rangeOf: RangeOf): number;
}

const TRUE = 1;
const FALSE = 2;
const UNKNOWN = 4;
const ANY = TRUE | FALSE | UNKNOWN;
const outcome = (match: Match): number => match === null ? UNKNOWN : match ? TRUE : FALSE;

function combine(left: number, right: number, neutral: number, decisive: number): number {
  let result = left & right & neutral | (left | right) & decisive;
  if (left & UNKNOWN && right & (neutral | UNKNOWN) || right & UNKNOWN && left & (neutral | UNKNOWN)) {result |= UNKNOWN;}
  return result;
}

function bindGroup(children: readonly Bound[], all: boolean): Bound {
  const [neutral, decisive] = all ? [TRUE, FALSE] : [FALSE, TRUE];
  return {
    bind(columns) {
      const tests = children.map((child) => child.bind(columns));
      return (row) => {
        let result: Match = all;
        for (const test of tests) {
          const match = test(row);
          if (match === !all) {return match;}
          if (match === null) {result = null;}
        }
        return result;
      };
    },
    outcomes: (rangeOf) => children.reduce((result, child) => combine(result, child.outcomes(rangeOf), neutral, decisive), neutral),
  };
}

function negate(child: Bound): Bound {
  return {
    bind(columns) {
      const test = child.bind(columns);
      return (row) => {
        const match = test(row);
        return match === null ? null : !match;
      };
    },
    outcomes(rangeOf) {
      const found = child.outcomes(rangeOf);
      return (found & TRUE ? FALSE : 0) | (found & FALSE ? TRUE : 0) | found & UNKNOWN;
    },
  };
}

type RangeOutcomes = (range: ValueRange) => number;

/** A test of one column. Null gives `onNull`, anything else goes through `match`. */
function columnTest(name: string, path: ColumnPath, match: (value: unknown) => Match, onNull: Match, range: RangeOutcomes): Bound {
  return {
    bind(columns) {
      const vector = columns[path.slot] as ColumnVector;
      if (path.path.length === 0) {
        return (row) => {
          const value = vector[row];
          return value === null || value === undefined ? onNull : match(value);
        };
      }
      const inner = { ...path, slot: 0 };
      return (row) => {
        const value = valueAt([vector[row]], inner);
        return value === null || value === undefined ? onNull : match(value);
      };
    },
    outcomes(rangeOf) {
      const known = rangeOf(name, path.type);
      if (!known) {return ANY;}
      return (known.nulls ? outcome(onNull) : 0) | (known.values ? range(known) : 0);
    },
  };
}

const EITHER: RangeOutcomes = () => TRUE | FALSE;

function holds(order: number, op: Comparison): boolean {
  switch (op) {
    case 'eq': return order === 0;
    case 'neq': return order !== 0;
    case 'lt': return order < 0;
    case 'lte': return order <= 0;
    case 'gt': return order > 0;
    case 'gte': return order >= 0;
  }
}

/** Compares as SQL does: both zeros are equal, and NaN equals itself and is the biggest number. */
function compareFloats(left: unknown, right: unknown): number {
  const [first, second] = [left as number, right as number];
  if (first < second) {return -1;}
  if (first > second) {return 1;}
  return first === second ? 0 : Number(Number.isNaN(first)) - Number(Number.isNaN(second));
}

const floats = new Set(['float', 'double']);
const wholeNumbers = new Set(['int', 'long']);
const scalars = new Set([
  'boolean', 'int', 'long', 'float', 'double', 'string', 'binary', 'date', 'timestamp', 'timestamp_millis', 'timestamp_ntz',
  'timestamp_ntz_millis', 'time_millis', 'time_micros', 'uuid', 'decimal', 'fixed', 'enum',
]);

interface Literal {
  readonly value: unknown;
  readonly compare: Compare;
}

const numeric = /^[+-]?(\d+\.?\d*|\.\d+)(e[+-]?\d+)?$/iu;

/** Turns a value to compare with into the column's internal form. Null stays null. */
function literal(value: unknown, type: HudiType, column: string): Literal {
  const compare = floats.has(kindOf(type)) ? compareFloats : comparator(type);
  if (value === null || value === undefined) {return { value: null, compare };}
  if (floats.has(kindOf(type))) {
    const number = typeof value === 'string' && numeric.test(value) || typeof value === 'bigint' ? Number(value) : value;
    return { value: type === 'float' && typeof number === 'number' ? Math.fround(number) : valueWriter({ name: column, type, nullable: false })(number), compare };
  }
  if (typeof type === 'object' && type.type === 'decimal' && (typeof value === 'string' && numeric.test(value) || typeof value === 'number' || typeof value === 'bigint')) {
    const text = String(value);
    const [mantissa = '', exponent = '0'] = text.toLowerCase().split('e');
    const scale = Math.max(type.scale, (mantissa.split('.')[1] ?? '').length - Number(exponent));
    const own = valueWriter({ name: column, type: { type: 'decimal', precision: 1000, scale }, nullable: false })(text);
    if (scale === type.scale) {return { value: own, compare };}
    return { value: own, compare: (left, right) => compare(rescale(left as bigint, type.scale, scale), right) };
  }
  const input = typeof value === 'string' && wholeNumbers.has(kindOf(type)) && numeric.test(value) ? Number(value) : value;
  return { value: valueWriter({ name: column, type, nullable: false })(input), compare };
}

function bindComparison(name: string, path: ColumnPath, op: Comparison, input: unknown): Bound {
  const kind = kindOf(path.type);
  if (wholeNumbers.has(kind) && typeof input === 'number' && !Number.isInteger(input) && Number.isFinite(input)) {
    // No whole number equals 1.5, and every one below it is also below 2.
    if (op === 'eq' || op === 'neq') {return columnTest(name, path, () => op === 'neq', null, () => op === 'neq' ? TRUE : FALSE);}
    return bindComparison(name, path, op === 'lt' || op === 'lte' ? 'lt' : 'gte', Math.ceil(input));
  }
  const { value, compare } = literal(input, path.type, name);
  if (value === null) {return columnTest(name, path, () => null, null, () => UNKNOWN);}
  return columnTest(name, path, (own) => holds(compare(own, value), op), null, comparisonOutcomes(kind, op, value, compare));
}

function comparisonOutcomes(kind: string, op: Comparison, value: unknown, compare: Compare): RangeOutcomes {
  return ({ min, max }) => {
    const low = min === undefined ? -Infinity : compare(min, value);
    // Writers leave NaN out of the statistics, and it is bigger than any other number.
    const high = max === undefined || floats.has(kind) ? Infinity : compare(max, value);
    const [canMatch, canFail] = op === 'eq' ? [low <= 0 && high >= 0, low < 0 || high > 0]
      : op === 'neq' ? [low < 0 || high > 0, low <= 0 && high >= 0]
        : op === 'lt' || op === 'lte' ? [holds(low, op), !holds(high, op)] : [holds(high, op), !holds(low, op)];
    return (canMatch ? TRUE : 0) | (canFail ? FALSE : 0);
  };
}

/** Values that a `Set` finds by themselves. Bytes need a comparison. */
const hashed = new Set([...scalars].filter((kind) => kind !== 'binary' && kind !== 'fixed'));

function bindMembership(name: string, path: ColumnPath, inputs: readonly unknown[]): Bound {
  const kind = kindOf(path.type);
  const present = inputs.filter((value) => value !== null && value !== undefined);
  const missing: Match = present.length === inputs.length ? false : null;
  const fits = present.filter((value) => !(wholeNumbers.has(kind) && typeof value === 'number' && !Number.isInteger(value)));
  const literals = fits.map((value) => literal(value, path.type, name));
  const compare = floats.has(kind) ? compareFloats : comparator(path.type);
  const plain = literals.every((item) => item.compare === compare || kind !== 'decimal');
  const sorted = literals.map(({ value }) => value).sort(compare);
  const members = hashed.has(kind) && plain ? new Set(sorted) : undefined;
  const match = members ? (value: unknown): Match => members.has(value) || missing
    : (value: unknown): Match => literals.some((item) => item.compare(value, item.value) === 0) || missing;
  return columnTest(name, path, match, null, ({ min, max }) => {
    if (!plain) {return TRUE | outcome(missing);}
    let start = 0;
    let end = min === undefined ? 0 : sorted.length;
    while (start < end) {
      const middle = start + end >>> 1;
      if (compare(sorted[middle], min) < 0) {start = middle + 1;} else {end = middle;}
    }
    // NaN sorts last and may be there although the statistics do not say so.
    const nan = floats.has(kind) && Number.isNaN(sorted.at(-1));
    const first = sorted[start];
    if (!nan && (start >= sorted.length || max !== undefined && compare(first, max) > 0)) {return outcome(missing);}
    const only = !floats.has(kind) && min !== undefined && max !== undefined && compare(first, min) === 0 && compare(first, max) === 0;
    return only ? TRUE : TRUE | outcome(missing);
  });
}

function prefixOutcomes(prefix: string, whole: boolean, compare: Compare): RangeOutcomes {
  if (prefix === '') {return whole ? () => TRUE : EITHER;}
  return ({ min, max }) => {
    if (max !== undefined && compare(max, prefix) < 0) {return FALSE;}
    if (min !== undefined && compare(min, prefix) > 0 && !(min as string).startsWith(prefix)) {return FALSE;}
    const all = whole && min !== undefined && max !== undefined && (min as string).startsWith(prefix) && (max as string).startsWith(prefix);
    return all ? TRUE : TRUE | FALSE;
  };
}

function bindLike(name: string, path: ColumnPath, pattern: string): Bound {
  let source = '';
  let prefix: string | undefined;
  let plain = '';
  for (let index = 0; index < pattern.length; index++) {
    let char = pattern[index] as string;
    if (char === '%' || char === '_') {
      prefix ??= plain;
      source += char === '%' ? '.*' : '.';
      continue;
    }
    if (char === '\\' && index + 1 < pattern.length) {char = pattern[++index] as string;}
    plain += char;
    source += char.replace(/[\\^$.*+?()[\]{}|/-]/gu, '\\$&');
  }
  const test = new RegExp(`^(?:${source})$`, 'su');
  const compare = comparator('string');
  return columnTest(name, path, (value) => test.test(value as string), null,
    prefix === undefined ? comparisonOutcomes('string', 'eq', plain, compare) : prefixOutcomes(prefix, false, compare));
}

function bindCondition(item: ColumnCondition, columns: readonly HudiField[]): Bound {
  const { column: name, op } = item;
  const path = columnPath(columns, name);
  if (!path) {throw invalid(`The table has no column ${JSON.stringify(name)}`);}
  const { type } = path;
  if (op === 'is-null') {return columnTest(name, path, () => false, true, () => FALSE);}
  if (op === 'not-null') {return columnTest(name, path, () => true, false, () => TRUE);}
  if (!scalars.has(kindOf(type))) {throw invalid(`Column ${name} is ${describeType(type)} and can only be tested for null`);}
  switch (op) {
    case 'in': case 'not-in': {
      if (!Array.isArray(item.values)) {throw invalid(`The condition on ${name} needs a list of values`);}
      const member = bindMembership(name, path, item.values);
      return op === 'in' ? member : negate(member);
    }
    case 'is-nan': case 'not-nan': {
      if (!floats.has(kindOf(type))) {throw invalid(`Column ${name} is ${describeType(type)}, which has no NaN`);}
      const wanted = op === 'is-nan';
      return columnTest(name, path, (value) => Number.isNaN(value) === wanted, !wanted, EITHER);
    }
    case 'starts-with': case 'not-starts-with': case 'like': case 'not-like': {
      const text = item.value;
      if (typeof text !== 'string' || !['string', 'uuid', 'enum'].includes(kindOf(type))) {throw invalid(`The ${op} condition on ${name} needs a text column and a text`);}
      const bound = op === 'like' || op === 'not-like' ? bindLike(name, path, text)
        : columnTest(name, path, (value) => (value as string).startsWith(text), null, prefixOutcomes(text, true, comparator('string')));
      return op.startsWith('not') ? negate(bound) : bound;
    }
    case 'eq': case 'neq': case 'lt': case 'lte': case 'gt': case 'gte': return bindComparison(name, path, op, item.value);
    default: throw invalid(`Unknown operator ${JSON.stringify(op)} in a condition on ${name}`);
  }
}

function bindPredicate(item: Predicate, columns: readonly HudiField[]): Bound {
  if (item.op === 'not') {return negate(bindPredicate(item.predicate, columns));}
  if ('predicates' in item) {return bindGroup(item.predicates.map((child) => bindPredicate(child, columns)), item.op === 'and');}
  if (typeof item.column !== 'string') {throw invalid('A condition needs a column');}
  return bindCondition(item, columns);
}

/** Names of the columns that a condition looks at, with a dot for those within structs. */
function pathsOf(item: Predicate, found: Set<string>): Set<string> {
  if (item.op === 'not') {pathsOf(item.predicate, found);}
  else if ('predicates' in item) {for (const child of item.predicates) {pathsOf(child, found);}}
  else {found.add(item.column);}
  return found;
}

/** @internal A condition whose columns and values were checked against a schema. */
export class Condition {
  /** The top-level columns that the condition needs. */
  readonly columns: readonly string[];
  /** The columns it tests. Those within structs have a dot in their names. */
  readonly paths: readonly string[];

  constructor(readonly predicate: Predicate, private readonly schema: readonly HudiField[]) {
    bindPredicate(predicate, schema);
    this.paths = [...pathsOf(predicate, new Set())];
    this.columns = [...new Set(this.paths.map((path) => schema.some(({ name }) => name === path) ? path : path.split('.')[0] as string))];
  }

  static parse(filter: string | Predicate, schema: readonly HudiField[]): Condition {
    return new Condition(typeof filter === 'string' ? parseFilter(filter) : filter, schema);
  }

  /** Binds the condition to vectors that belong to these columns. */
  tester(fields: readonly HudiField[]): (columns: readonly ColumnVector[]) => (row: number) => boolean {
    const bound = bindPredicate(this.predicate, fields);
    return (columns) => {
      const test = bound.bind(columns);
      return (row) => test(row) === true;
    };
  }

  /** `none` when no row can match, `all` when every row does. */
  match(rangeOf: RangeOf): 'none' | 'some' | 'all' {
    const found = bindPredicate(this.predicate, this.schema).outcomes(rangeOf);
    if (!(found & TRUE)) {return 'none';}
    return found === TRUE ? 'all' : 'some';
  }
}
