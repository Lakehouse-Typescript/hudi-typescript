import { predicateResult } from './callbacks.js';
import { invalid } from './errors.js';
import { partitionKey } from './key-generator.js';
import type { KeyGenerator } from './key-generator.js';
import type { Change, Merger } from './merge.js';
import type { ColumnVector } from './parquet-read.js';
import { rowReader } from './row-values.js';
import type { HudiField } from './schema.js';

/** Rows to write: a list, or anything that gives them one after the other. */
export type RowSource<RowType extends object> = Iterable<Readonly<RowType>> | AsyncIterable<Readonly<RowType>>;

/** @internal Rows to write, by column and in the package's own form, with the keys and partitions they get. */
export class WriteBatch {
  readonly columns: unknown[][];
  /** Empty for tables without a record key. */
  readonly keys: string[] = [];
  readonly partitions: string[] = [];
  /** Rows that take the row with their key away instead of replacing it. */
  readonly deleted = new Set<number>();

  constructor(readonly fields: readonly HudiField[]) {
    this.columns = fields.map(() => []);
  }

  get rows(): number {return this.partitions.length;}

  values(row: number): unknown[] {
    return this.columns.map((column) => column[row]);
  }

  /** Adds a row and returns its number. */
  push(values: readonly unknown[], key: string | undefined, partition: string): number {
    for (let index = 0; index < this.columns.length; index++) {(this.columns[index] as unknown[]).push(values[index]);}
    if (key !== undefined) {this.keys.push(key);}
    return this.partitions.push(partition) - 1;
  }
}

/** @internal Takes rows from the outside, a limited number at a time. */
export class BatchReader<RowType extends object> {
  private readonly read: (row: unknown) => unknown[];
  private readonly source: Iterator<Readonly<RowType>> | AsyncIterator<Readonly<RowType>>;
  private readonly isAsync: boolean;
  private count = 0;
  private done = false;

  constructor(
    rows: RowSource<RowType>, private readonly fields: readonly HudiField[], private readonly generator: KeyGenerator,
    private readonly isDelete?: ((row: Readonly<RowType>) => boolean),
  ) {
    this.read = rowReader(fields);
    this.isAsync = Symbol.asyncIterator in Object(rows);
    if (!this.isAsync && !(Symbol.iterator in Object(rows)) || typeof rows === 'string') {throw invalid('Rows have to be given as a list or an (async) iterable');}
    this.source = this.isAsync ? (rows as AsyncIterable<Readonly<RowType>>)[Symbol.asyncIterator]() : (rows as Iterable<Readonly<RowType>>)[Symbol.iterator]();
  }

  /** The next rows, or undefined after the last one. */
  async next(limit = Infinity, signal?: AbortSignal): Promise<WriteBatch | undefined> {
    if (this.done) {return undefined;}
    const batch = new WriteBatch(this.fields);
    const { columns, keys, partitions, deleted } = batch;
    const { generator: { key, partition }, read, isDelete, source } = this;
    try {
      while (partitions.length < limit) {
        const result = this.isAsync ? await source.next() : source.next() as IteratorResult<Readonly<RowType>>;
        if (result.done) {this.done = true; break;}
        const at = partitions.length;
        let values: unknown[];
        try {values = read(result.value);} catch (error) {throw error instanceof Error ? invalid(`Row ${this.count}: ${error.message}`, error) : error;}
        // Keys come from the columns, so these are filled first.
        for (let index = 0; index < columns.length; index++) {(columns[index] as unknown[]).push(values[index]);}
        if (key) {keys.push(key(columns, at));}
        partitions.push(partition(columns, at));
        if (isDelete && predicateResult(isDelete(result.value), 'deleteWhen')) {deleted.add(at);}
        this.count++;
        if ((at & 0xffff) === 0) {signal?.throwIfAborted();}
      }
    } catch (error) {
      await this.close();
      throw error;
    }
    return batch.rows > 0 ? batch : undefined;
  }

  /** Lets go of a source that was not read to its end. */
  async close(): Promise<void> {
    if (this.done) {return;}
    this.done = true;
    await this.source.return?.();
  }
}

/** @internal Marks the rows that say about themselves that they are deletes. */
export function markDeletes(batch: WriteBatch, merger: Merger): void {
  if (!merger.marksDeletes) {return;}
  for (let row = 0; row < batch.rows; row++) {if (merger.row(batch.values(row)).deleted) {batch.deleted.add(row);}}
}

/**
 * @internal Leaves one row for each key, by the rules of the table, and returns the rows that stay. `scope` is what a key has to be
 * unique in.
 */
export function mergeDuplicates(batch: WriteBatch, merger: Merger, scope: 'table' | 'partition'): number[] {
  const { keys, partitions, columns, deleted, rows } = batch;
  const kept = new Map<string, number>();
  const change = (row: number): Change => {
    const own = merger.row(batch.values(row));
    return deleted.has(row) ? { ...own, deleted: true } : own;
  };
  for (let row = 0; row < rows; row++) {
    const key = scope === 'table' ? keys[row] as string : partitionKey(partitions[row] as string, keys[row] as string);
    const older = kept.get(key);
    if (older === undefined) {kept.set(key, row); continue;}
    const [left, right] = [change(older), change(row)];
    const result = merger.combine(left, right);
    if (result === left) {continue;}
    kept.set(key, row);
    if (result === right) {continue;}
    if (result.deleted) {deleted.add(row);} else {deleted.delete(row);}
    if (result.values) {for (const [index, value] of result.values.entries()) {(columns[index] as unknown[])[row] = value;}}
  }
  return kept.size === rows ? Array.from({ length: rows }, (_, row) => row) : [...kept.values()].sort((left, right) => left - right);
}

/** @internal The values of some rows. */
export function gather(column: ColumnVector, rows: ArrayLike<number>, from = 0, to = rows.length): unknown[] {
  const values: unknown[] = Array(to - from);
  for (let index = from; index < to; index++) {values[index - from] = column[rows[index] as number];}
  return values;
}
