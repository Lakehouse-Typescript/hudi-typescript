import { compareUtf8 } from './bytes.js';
import { deleteDecimalScale } from './log-format.js';
import type { StoredOrdering } from './log-format.js';
import type { HudiField, HudiType } from './schema.js';
import { compareBytes } from './text.js';
import { rescale } from './values.js';

export type Compare = (left: unknown, right: unknown) => number;

function compareNumbers(left: number, right: number): number {
  if (left < right) {return -1;}
  if (left > right) {return 1;}
  if (left === right) {return left !== 0 ? 0 : Number(Object.is(right, -0)) - Number(Object.is(left, -0));}
  return Number(Number.isNaN(left)) - Number(Number.isNaN(right));
}

/** @internal Compares two values of one type as Java does: NaN is the biggest number, texts go by their bytes. */
export function comparator(type: HudiType): Compare {
  const kind = typeof type === 'string' ? type : type.type;
  switch (kind) {
    case 'float': case 'double': case 'int': case 'date': case 'time_millis':
      return (left, right) => compareNumbers(left as number, right as number);
    case 'boolean': return (left, right) => Number(left) - Number(right);
    case 'binary': case 'fixed': return (left, right) => compareBytes(left as Uint8Array, right as Uint8Array);
    case 'string': case 'uuid': case 'enum': return (left, right) => compareUtf8(left as string, right as string);
    default: return (left, right) => (left as bigint) < (right as bigint) ? -1 : (left as bigint) > (right as bigint) ? 1 : 0;
  }
}

/** Spark has no milliseconds: orderings of such columns are kept in microseconds. */
function isMillis(type: HudiType): boolean {
  return type === 'timestamp_millis' || type === 'timestamp_ntz_millis';
}

/** @internal A column, or a field inside one. */
export interface ColumnPath {
  readonly slot: number;
  readonly path: readonly string[];
  readonly type: HudiType;
  readonly nullable: boolean;
}

/** @internal Finds a column by its name or by a path such as `meta.ts`. */
export function columnPath(columns: readonly HudiField[], name: string): ColumnPath | undefined {
  const exact = columns.findIndex((column) => column.name === name);
  if (exact >= 0) {
    const { type, nullable } = columns[exact] as HudiField;
    return { slot: exact, path: [], type, nullable };
  }
  const [first, ...path] = name.split('.');
  const slot = columns.findIndex((column) => column.name === first);
  let field = columns[slot];
  let nullable = field?.nullable ?? false;
  for (const step of path) {
    const parent = field?.type;
    field = typeof parent === 'object' && parent.type === 'struct' ? parent.fields.find((child) => child.name === step) : undefined;
    nullable ||= field?.nullable ?? false;
  }
  return field === undefined || path.length === 0 ? undefined : { slot, path, type: field.type, nullable };
}

/** @internal */
export function valueAt(row: ArrayLike<unknown>, { slot, path }: ColumnPath): unknown {
  let value = row[slot];
  for (const step of path) {
    if (value === null || value === undefined) {return null;}
    value = (value as Record<string, unknown>)[step];
  }
  return value;
}

/**
 * How rows of a table with some ordering fields rank. An ordering is a value, or a list of values when there are
 * several fields. Null stands for a missing one.
 * @internal
 */
export class Ordering {
  private readonly compares: readonly Compare[];

  constructor(private readonly types: readonly HudiType[]) {
    this.compares = types.map(comparator);
  }

  /** Reads the ordering of a row whose ordering fields are at these places. */
  of(row: ArrayLike<unknown>, slots: readonly ColumnPath[]): unknown {
    if (slots.length === 0) {return null;}
    if (slots.length === 1) {return this.normalize(valueAt(row, slots[0] as ColumnPath), 0);}
    return slots.map((slot, index) => this.normalize(valueAt(row, slot), index));
  }

  private normalize(value: unknown, index: number): unknown {
    const type = this.types[index];
    if (value === null || value === undefined) {return type === 'int' ? 0 : null;}
    return type !== undefined && isMillis(type) ? (value as bigint) * 1000n : value;
  }

  /** Converts the ordering in a delete block. Null when the delete has none, which makes it win. */
  ofDelete(stored: StoredOrdering | undefined): unknown {
    if (!stored || this.types.length === 0 || stored.type === 'int' && stored.value === 0) {return null;}
    if (this.types.length > 1) {
      if (stored.type !== 'array' || !Array.isArray(stored.value) || stored.value.length !== this.types.length) {return null;}
      return stored.value.map((item, index) => this.convert(item as StoredOrdering | undefined, index));
    }
    if (stored.type === 'array') {return this.convert((stored.value as (StoredOrdering | undefined)[])[0], 0);}
    return this.convert(stored, 0);
  }

  private convert(stored: StoredOrdering | undefined, index: number): unknown {
    const type = this.types[index];
    if (!stored || type === undefined) {return type === 'int' ? 0 : null;}
    const { type: kind, value } = stored;
    const wanted = typeof type === 'string' ? type : type.type;
    switch (wanted) {
      case 'int': case 'date': return kind === 'int' || kind === 'date' ? value : null;
      case 'time_millis': return kind === 'int' ? value : null;
      case 'float': case 'double': return kind === 'float' || kind === 'double' ? value : null;
      case 'string': case 'uuid': case 'enum': return kind === 'string' ? value : null;
      case 'boolean': return kind === 'boolean' ? value : null;
      case 'binary': case 'fixed': return kind === 'binary' ? value : null;
      case 'decimal': return kind === 'decimal' && typeof type === 'object' && type.type === 'decimal'
        ? rescale(value as bigint, deleteDecimalScale, type.scale) : null;
      default: return typeof value === 'bigint' && kind !== 'decimal' ? value : kind === 'int' ? BigInt(value as number) : null;
    }
  }

  /** A delete without an ordering applies whatever the row it meets has. */
  isMissing(ordering: unknown): boolean {
    return ordering === null || this.types.length === 1 && this.types[0] === 'int' && ordering === 0;
  }

  compare(left: unknown, right: unknown): number {
    if (this.types.length > 1 && Array.isArray(left) && Array.isArray(right)) {
      for (const [index, compare] of this.compares.entries()) {
        const result = compareNullable(compare, left[index], right[index]);
        if (result !== 0) {return result;}
      }
      return 0;
    }
    return compareNullable(this.compares[0] as Compare, left, right);
  }
}

function compareNullable(compare: Compare, left: unknown, right: unknown): number {
  if (left === null || right === null) {return Number(left !== null) - Number(right !== null);}
  return compare(left, right);
}
