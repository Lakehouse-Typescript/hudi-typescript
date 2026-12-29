import type { Predicate, RowFilter } from './predicate.js';
import type { ProgressCallback } from './progress.js';
import type { Row } from './schema-builder.js';

/** Columns that Hudi adds to every row. Reads return them when `columns` names them. */
export type MetaColumn =
  | '_hoodie_commit_time' | '_hoodie_commit_seqno' | '_hoodie_record_key' | '_hoodie_partition_path' | '_hoodie_file_name';

export type ReadColumnName<RowType extends object = Row> = Extract<keyof RowType, string> | MetaColumn;

/** Whether these are all names, which stands for no choice of columns. A choice of every one of them is a tuple. */
type IsAnyColumn<RowType extends object, Columns extends readonly string[]> = string extends Columns[number] ? true
  : number extends Columns['length'] ? [ReadColumnName<RowType>] extends [Columns[number]] ? true : false : false;

/** A row with only some columns. */
export type SelectedRow<RowType extends object, Columns extends readonly string[]> = IsAnyColumn<RowType, Columns> extends true ? RowType : {
  [Name in Columns[number]]: Name extends keyof RowType ? RowType[Name] : string;
};

/**
 * A point on the timeline: an instant time such as `20250131120000000`, a date with or without a time
 * (`2025-01-31 12:00:00`), an ISO string with a zone, or a `Date`.
 */
export type TimeInput = string | Date;

export interface ReadOptions<
  RowType extends object = Row, Columns extends readonly ReadColumnName<RowType>[] = readonly ReadColumnName<RowType>[],
> {
  /** Defaults to all columns of the schema. */
  readonly columns?: Columns;
  readonly where?: RowFilter<RowType>;
  readonly limit?: number;
  /** `read-optimized` reads the base files of a merge-on-read table and leaves out the changes in its log files. */
  readonly mode?: 'snapshot' | 'read-optimized';
  /** Only rows that commits after this time wrote. `earliest` takes all commits on the timeline. */
  readonly since?: TimeInput | 'earliest';
  /** With `since`: only rows of commits up to this time, as they were then. */
  readonly until?: TimeInput;
  readonly signal?: AbortSignal;
  readonly onProgress?: ProgressCallback;
}

export type KeyReadOptions<
  RowType extends object = Row, Columns extends readonly ReadColumnName<RowType>[] = readonly ReadColumnName<RowType>[],
> = Pick<ReadOptions<RowType, Columns>, 'columns' | 'signal'>;

export type ColumnarScanOptions<
  RowType extends object = Row, Columns extends readonly ReadColumnName<RowType>[] = readonly ReadColumnName<RowType>[],
> = ReadOptions<RowType, Columns> & {
  /** The most rows in one batch. Defaults to 65,536. */
  readonly batchSize?: number;
};

/** Rows as one array per column. Columns without nulls can be typed arrays. */
export interface ColumnarBatch<RowType extends object = Row> {
  readonly columns: { readonly [Name in keyof RowType]: ArrayLike<RowType[Name]> };
  readonly rowCount: number;
}

/** @internal Copy dates and the visible bytes of a filter or key, including views into shared buffers. */
export function captureLiteral(value: unknown): unknown {
  if (value instanceof Uint8Array) {return new Uint8Array(value);}
  if (value instanceof Date) {return new Date(value);}
  return value;
}

// A condition is bound repeatedly, first to indexes and then to the files they select.
function capturePredicate(item: Predicate): Predicate {
  if (item.op === 'not') {return { op: 'not', predicate: capturePredicate(item.predicate) };}
  if ('predicates' in item) {return { op: item.op, predicates: item.predicates.map(capturePredicate) };}
  const copy = { ...item };
  if (copy.options) {copy.options = { ...copy.options };}
  if ('values' in copy && Array.isArray(copy.values)) {copy.values = copy.values.map(captureLiteral);}
  if ('value' in copy) {copy.value = captureLiteral(copy.value);}
  return copy;
}

/** @internal Keep callbacks and the cancellation signal live while the scan owns its filter and projection. */
export function captureReadOptions({ columns, where, ...options }: ReadOptions): ReadOptions {
  return {
    ...options,
    ...(columns !== undefined && { columns: Array.isArray(columns) ? [...columns] : columns }),
    ...(where !== undefined && { where: typeof where === 'object' && where !== null ? capturePredicate(where) : where }),
  };
}
