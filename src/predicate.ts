import { invalid } from './errors.js';
import { parseFilter } from './filter-parser.js';
import { columnFunction, resultKey } from './functions.js';
import type { ColumnFunction, FunctionName } from './functions.js';
import { columnPath, comparator, valueAt } from './ordering.js';
import type { ColumnPath, Compare } from './ordering.js';
import type { ColumnVector } from './parquet-read.js';
import { valueWriter } from './row-values.js';
import { describeType, kindOf } from './schema.js';
import type { HudiField, HudiType } from './schema.js';
import type { Row } from './schema-builder.js';
import { floorDiv } from './values.js';

type Comparison = 'eq' | 'neq' | 'lt' | 'lte' | 'gt' | 'gte';

/** The column names of a row type, for conditions. A dot reaches into a struct: `address.city`. */
type ColumnName<RowType extends object> = Extract<keyof RowType, string> | `${Extract<keyof RowType, string>}.${string}`;

/** A function to call on a column before it is compared, such as `{ function: 'lower' }`. It works as in Spark, with times in UTC. */
interface FunctionCall {
  readonly function?: FunctionName;
  /** The other arguments of the function, by name: `{ pos: 1, len: 3 }`. */
  readonly options?: Readonly<Record<string, string | number>>;
}

export type ColumnCondition<RowType extends object = Row> = { readonly column: ColumnName<RowType> } & FunctionCall & (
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
  /** For columns of floats: true if `max` is NaN in case any value is. Many writers leave NaN out of the statistics without a word. */
  readonly heedsNaN?: boolean | undefined;
  /** False only for a value that is not there. */
  readonly mightHave?: ((value: unknown) => boolean) | undefined;
}

/** @internal Undefined for columns without statistics. */
export type RangeOf = (column: string, type: HudiType) => ValueRange | undefined;

/** @internal What is known about the results of a function, by its {@link resultKey}. */
export type ResultRangeOf = (key: string, type: HudiType) => ValueRange | undefined;

interface Ranges {
  readonly columns: RangeOf;
  readonly results: ResultRangeOf | undefined;
}

/** What a condition tests: a column, or what a function makes of it. */
interface Operand {
  readonly column: string;
  /** What messages call it. */
  readonly name: string;
  readonly path: ColumnPath;
  /** The type of the values that are compared. */
  readonly type: HudiType;
  readonly call?: ColumnFunction & { readonly key: string };
}

interface Bound {
  /** Map table column slots to the projection of this batch. */
  bind(columns: readonly ColumnVector[], slots: readonly number[]): Test;
  /** The outcomes that rows with these values can have, as a set of the bits below. */
  outcomes(ranges: Ranges): number;
  /** Candidate values for an index lookup, when the predicate restricts this column. */
  listed?(column: string): unknown[] | undefined;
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
    bind(columns, slots) {
      const tests = children.map((child) => child.bind(columns, slots));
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
    outcomes: (ranges) => children.reduce((result, child) => combine(result, child.outcomes(ranges), neutral, decisive), neutral),
    listed(column) {
      const lists = children.map((child) => child.listed?.(column));
      if (!all) {return lists.every((list) => list !== undefined) ? [...new Set(lists.flat())] : undefined;}
      let shortest: unknown[] | undefined;
      for (const list of lists) {
        if (list && (!shortest || list.length < shortest.length)) {shortest = list;}
      }
      return shortest;
    },
  };
}

function negate(child: Bound): Bound {
  return {
    bind(columns, slots) {
      const test = child.bind(columns, slots);
      return (row) => {
        const match = test(row);
        return match === null ? null : !match;
      };
    },
    outcomes(ranges) {
      const found = child.outcomes(ranges);
      return (found & TRUE ? FALSE : 0) | (found & FALSE ? TRUE : 0) | found & UNKNOWN;
    },
  };
}

type RangeOutcomes = (range: ValueRange) => number;

function rangeOf({ column, path, type, call }: Operand, { columns, results }: Ranges): ValueRange | undefined {
  const own = call && results?.(call.key, type);
  if (own) {return own;}
  const known = columns(column, path.type);
  if (!known || !call) {return known;}
  if (!known.values) {return { nulls: true, values: false };}
  const { min, max, nulls } = known;
  if (min === undefined || max === undefined) {return undefined;}
  const isOneValue = !floats.has(kindOf(path.type)) && comparator(path.type)(min, max) === 0;
  if (!isOneValue && !call.isMonotonic) {return undefined;}
  const [low, high] = [call.apply(min), call.apply(max)];
  return low === null || high === null ? { nulls: true, values: false } : { min: low, max: high, nulls, values: true };
}

/** A test of an operand. Null gives `onNull`, anything else goes through `match`. */
function operandTest(operand: Operand, match: (value: unknown) => Match, onNull: Match, range: RangeOutcomes, candidates?: Iterable<unknown>): Bound {
  const { path, call } = operand;
  const test = (value: unknown): Match => {
    if (value === null || value === undefined) {return onNull;}
    if (!call) {return match(value);}
    const result = call.apply(value);
    return result === null ? onNull : match(result);
  };
  return {
    bind(columns, slots) {
      const vector = columns[slots[path.slot] as number] as ColumnVector;
      if (path.path.length === 0) {return (row) => test(vector[row]);}
      const inner = { ...path, slot: 0 };
      return (row) => test(valueAt([vector[row]], inner));
    },
    outcomes(ranges) {
      const known = rangeOf(operand, ranges);
      if (!known) {return ANY;}
      return (known.nulls ? outcome(onNull) : 0) | (known.values ? range(known) : 0);
    },
    listed(column) {
      if (!candidates || call || operand.column !== column || floats.has(kindOf(operand.type))) {return undefined;}
      return [...candidates];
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
const scalars = new Set([
  'boolean', 'int', 'long', 'float', 'double', 'string', 'binary', 'date', 'timestamp', 'timestamp_millis', 'timestamp_ntz',
  'timestamp_ntz_millis', 'time_millis', 'time_micros', 'uuid', 'decimal', 'fixed', 'enum',
]);

interface Literal {
  readonly value: unknown;
  readonly compare: Compare;
  /** No stored value can equal this literal, so it cannot be a lookup key. */
  readonly inexact?: boolean;
}

const numeric = /^[+-]?(\d+\.?\d*|\.\d+)(e[+-]?\d+)?$/iu;

/**
 * Express a boundary in the column's units once, when binding the filter.
 * If it lies between two values, even the lower one is strictly less than it.
 */
function scaledLiteral(type: HudiType, compare: Compare, units: bigint, divisor: bigint): Literal {
  const lower = divisor === 1n ? units : floorDiv(units, divisor);
  if ((type === 'int' || type === 'long') && BigInt.asIntN(type === 'int' ? 32 : 64, lower) !== lower) {
    return { value: lower, compare: () => lower < 0n ? 1 : -1, inexact: true };
  }
  const value = type === 'int' || type === 'time_millis' ? Number(lower) : lower;
  if (divisor === 1n || units % divisor === 0n) {return { value, compare };}
  return { value, compare: (left, right) => compare(left, right) || -1, inexact: true };
}

function decimalLiteral(text: string, type: HudiType, column: string, compare: Compare, scale: number): Literal {
  const [mantissa = '', exponent = '0'] = text.toLowerCase().split('e');
  const extra = Math.max(0, (mantissa.split('.')[1] ?? '').length - Number(exponent) - scale);
  if (extra > 1000) {throw invalid(`Decimal out of range: ${text}`);}
  const parse = valueWriter({ name: column, type: { type: 'decimal', precision: 1000, scale: scale + extra }, nullable: false });
  return scaledLiteral(type, compare, parse(text) as bigint, 10n ** BigInt(extra));
}

/** Turns a value to compare with into the column's internal form. Null stays null. */
function literal(value: unknown, type: HudiType, column: string): Literal {
  const compare = floats.has(kindOf(type)) ? compareFloats : comparator(type);
  if (value === null || value === undefined) {return { value: null, compare };}
  if (floats.has(kindOf(type))) {
    const number = typeof value === 'string' && numeric.test(value) || typeof value === 'bigint' ? Number(value) : value;
    return { value: type === 'float' && typeof number === 'number' ? Math.fround(number) : valueWriter({ name: column, type, nullable: false })(number), compare };
  }
  if (type === 'timestamp_millis' || type === 'timestamp_ntz_millis' || type === 'time_millis') {
    const micros = type === 'time_millis' ? 'time_micros' : type === 'timestamp_millis' ? 'timestamp' : 'timestamp_ntz';
    const units = valueWriter({ name: column, type: micros, nullable: false })(value) as bigint;
    return scaledLiteral(type, compare, units, 1000n);
  }
  if (type === 'int' || type === 'long') {
    if (typeof value === 'bigint' || typeof value === 'number' && Number.isSafeInteger(value)) {
      return scaledLiteral(type, compare, BigInt(value), 1n);
    }
    // An unsafe JS integer has already lost digits. Let the normal writer reject it.
    if (typeof value === 'string' && numeric.test(value) || typeof value === 'number' && Number.isFinite(value) && !Number.isInteger(value)) {
      return decimalLiteral(String(value), type, column, compare, 0);
    }
  }
  if (typeof type === 'object' && type.type === 'decimal' && (typeof value === 'string' && numeric.test(value) || typeof value === 'number' || typeof value === 'bigint')) {
    return decimalLiteral(String(value), type, column, compare, type.scale);
  }
  return { value: valueWriter({ name: column, type, nullable: false })(value), compare };
}

function bindComparison(operand: Operand, op: Comparison, input: unknown): Bound {
  const { name, type } = operand;
  const kind = kindOf(type);
  const own = literal(input, type, name);
  if (own.inexact && (op === 'eq' || op === 'neq')) {
    return operandTest(operand, () => op === 'neq', null, () => op === 'neq' ? TRUE : FALSE, op === 'eq' ? [] : undefined);
  }
  const { value, compare } = own;
  if (value === null) {return operandTest(operand, () => null, null, () => UNKNOWN, op === 'eq' ? [] : undefined);}
  return operandTest(operand, (left) => holds(compare(left, value), op), null, comparisonOutcomes(kind, op, own), op === 'eq' ? [value] : undefined);
}

function comparisonOutcomes(kind: string, op: Comparison, { value, compare }: Literal): RangeOutcomes {
  return ({ min, max, mightHave, heedsNaN }) => {
    if ((op === 'eq' || op === 'neq') && mightHave && !mightHave(value)) {return op === 'eq' ? FALSE : TRUE;}
    const low = min === undefined ? -Infinity : compare(min, value);
    // NaN is bigger than any other number.
    const high = max === undefined || floats.has(kind) && !heedsNaN ? Infinity : compare(max, value);
    const [canMatch, canFail] = op === 'eq' ? [low <= 0 && high >= 0, low < 0 || high > 0]
      : op === 'neq' ? [low < 0 || high > 0, low <= 0 && high >= 0]
        : op === 'lt' || op === 'lte' ? [holds(low, op), !holds(high, op)] : [holds(high, op), !holds(low, op)];
    return (canMatch ? TRUE : 0) | (canFail ? FALSE : 0);
  };
}

/** Values that a `Set` finds by themselves. Bytes need a comparison. */
const hashed = new Set([...scalars].filter((kind) => kind !== 'binary' && kind !== 'fixed'));

/** First member at or above a row value or a file's lower bound. */
function lowerBound(sorted: readonly unknown[], value: unknown, compare: Compare): number {
  let start = 0;
  let end = sorted.length;
  while (start < end) {
    const middle = start + Math.floor((end - start) / 2);
    if (compare(sorted[middle], value) < 0) {start = middle + 1;} else {end = middle;}
  }
  return start;
}

function bindMembership(operand: Operand, inputs: readonly unknown[]): Bound {
  const { name, type } = operand;
  const kind = kindOf(type);
  let missing: Match = false;
  const members = hashed.has(kind) ? new Set<unknown>() : undefined;
  const bytes: unknown[] = [];
  // Iteration visits holes as undefined. Like an explicit NULL, they make a miss unknown.
  for (const input of inputs) {
    const { value, inexact } = literal(input, type, name);
    if (value === null) {missing = null;}
    else if (!inexact) {
      if (members) {members.add(value);} else {bytes.push(value);}
    }
  }
  const compare = floats.has(kind) ? compareFloats : comparator(type);
  const candidates = members ?? bytes;
  const sorted = [...candidates].sort(compare);
  const match = members ? (value: unknown): Match => members.has(value) || missing
    : (value: unknown): Match => {
      const index = lowerBound(sorted, value, compare);
      return index < sorted.length && compare(sorted[index], value) === 0 ? true : missing;
    };
  return operandTest(operand, match, null, ({ min, max, mightHave }) => {
    if (mightHave && !sorted.some(mightHave)) {return outcome(missing);}
    const start = min === undefined ? 0 : lowerBound(sorted, min, compare);
    // NaN sorts last and may be there although the statistics do not say so.
    const nan = floats.has(kind) && Number.isNaN(sorted.at(-1));
    const first = sorted[start];
    if (!nan && (start >= sorted.length || max !== undefined && compare(first, max) > 0)) {return outcome(missing);}
    const only = !floats.has(kind) && min !== undefined && max !== undefined && compare(first, min) === 0 && compare(first, max) === 0;
    return only ? TRUE : TRUE | outcome(missing);
  }, candidates);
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

function bindLike(operand: Operand, pattern: string): Bound {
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
    source += char.replace(/[\\^$.*+?()[\]{}|/]/gu, '\\$&');
  }
  const test = new RegExp(`^(?:${source})$`, 'su');
  const compare = comparator('string');
  return operandTest(operand, (value) => test.test(value as string), null,
    prefix === undefined ? comparisonOutcomes('string', 'eq', { value: plain, compare }) : prefixOutcomes(prefix, false, compare));
}

/** The options of a function as Hudi keeps them. */
function optionTexts({ options = {} }: FunctionCall): Record<string, string> {
  return Object.fromEntries(Object.entries(options).map(([key, value]) => [key, String(value)]));
}

function operandOf(item: ColumnCondition, columns: readonly HudiField[]): Operand {
  const { column, function: call } = item;
  const path = columnPath(columns, column);
  if (!path) {throw invalid(`The table has no column ${JSON.stringify(column)}`);}
  if (call === undefined) {return { column, name: column, path, type: path.type };}
  const options = optionTexts(item);
  const made = columnFunction(call, options, path.type, 'UTC', column);
  return { column, name: `${call}(${column})`, path, type: made.type, call: { ...made, key: resultKey(column, call, options) } };
}

function bindCondition(item: ColumnCondition, operand: Operand): Bound {
  const { name, type } = operand;
  const { op } = item;
  if (op === 'is-null') {return operandTest(operand, () => false, true, () => FALSE);}
  if (op === 'not-null') {return operandTest(operand, () => true, false, () => TRUE);}
  if (!scalars.has(kindOf(type))) {throw invalid(`Column ${name} is ${describeType(type)} and can only be tested for null`);}
  switch (op) {
    case 'in': case 'not-in': {
      if (!Array.isArray(item.values)) {throw invalid(`The condition on ${name} needs a list of values`);}
      const member = bindMembership(operand, item.values);
      return op === 'in' ? member : negate(member);
    }
    case 'is-nan': case 'not-nan': {
      if (!floats.has(kindOf(type))) {throw invalid(`Column ${name} is ${describeType(type)}, which has no NaN`);}
      const wanted = op === 'is-nan';
      return operandTest(operand, (value) => Number.isNaN(value) === wanted, !wanted, EITHER);
    }
    case 'starts-with': case 'not-starts-with': case 'like': case 'not-like': {
      const text = item.value;
      if (typeof text !== 'string' || !['string', 'uuid', 'enum'].includes(kindOf(type))) {throw invalid(`The ${op} condition on ${name} needs a text column and a text`);}
      const bound = op === 'like' || op === 'not-like' ? bindLike(operand, text)
        : operandTest(operand, (value) => (value as string).startsWith(text), null, prefixOutcomes(text, true, comparator('string')));
      return op.startsWith('not') ? negate(bound) : bound;
    }
    case 'eq': case 'neq': case 'lt': case 'lte': case 'gt': case 'gte': return bindComparison(operand, op, item.value);
    default: throw invalid(`Unknown operator ${JSON.stringify(op)} in a condition on ${name}`);
  }
}

function bindPredicate(item: Predicate, bind: (item: ColumnCondition) => Bound): Bound {
  if (item.op === 'not') {return negate(bindPredicate(item.predicate, bind));}
  if ('predicates' in item) {return bindGroup(item.predicates.map((child) => bindPredicate(child, bind)), item.op === 'and');}
  if (typeof item.column !== 'string') {throw invalid('A condition needs a column');}
  return bind(item);
}

/** @internal What a function makes of a column that a condition tests. */
export interface TestedResult {
  readonly column: string;
  readonly type: HudiType;
  readonly usesZone: boolean;
}

/** @internal A condition whose columns and values were checked against a schema. */
export class Condition {
  private readonly bound: Bound;
  private readonly positions = new Map<string, number>();
  /** The top-level columns that the condition needs. */
  readonly columns: readonly string[];
  /** The columns it tests. Those within structs have a dot in their names. */
  readonly paths: readonly string[];
  /** The function results it tests, by their {@link resultKey}. */
  readonly results: ReadonlyMap<string, TestedResult>;

  constructor(predicate: Predicate, schema: readonly HudiField[]) {
    const paths = new Set<string>();
    const results = new Map<string, TestedResult>();
    this.bound = bindPredicate(predicate, (item) => {
      const operand = operandOf(item, schema);
      const { column, path, type, call } = operand;
      paths.add(column);
      this.positions.set((schema[path.slot] as HudiField).name, path.slot);
      if (call) {results.set(call.key, { column, type, usesZone: call.usesZone });}
      return bindCondition(item, operand);
    });
    this.paths = [...paths];
    this.results = results;
    this.columns = [...this.positions.keys()];
  }

  static parse(filter: string | Predicate, schema: readonly HudiField[]): Condition {
    return new Condition(typeof filter === 'string' ? parseFilter(filter) : filter, schema);
  }

  /** Values of a column of which every matching row has one. Undefined if the condition leaves that open. */
  listed(column: string): unknown[] | undefined {
    return this.bound.listed?.(column);
  }

  /** Binds the condition to vectors that belong to these columns. */
  tester(fields: readonly HudiField[]): (columns: readonly ColumnVector[]) => (row: number) => boolean {
    // A scan and its key-only probes can read the same columns in different orders.
    const slots: number[] = [];
    for (const [name, position] of this.positions) {
      const slot = fields.findIndex((field) => field.name === name);
      if (slot < 0) {throw invalid(`The table has no column ${JSON.stringify(name)}`);}
      slots[position] = slot;
    }
    return (columns) => {
      const test = this.bound.bind(columns, slots);
      return (row) => test(row) === true;
    };
  }

  /** `none` when no row can match, `all` when every row does. */
  match(columns: RangeOf, results?: ResultRangeOf): 'none' | 'some' | 'all' {
    const found = this.bound.outcomes({ columns, results });
    if (!(found & TRUE)) {return 'none';}
    return found === TRUE ? 'all' : 'some';
  }
}
