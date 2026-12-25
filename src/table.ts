import { clean } from './cleaning.js';
import type { CleanOptions } from './cleaning.js';
import { cluster } from './clustering.js';
import type { ClusterOptions } from './clustering.js';
import { addedColumns, changeColumns, changedColumn } from './column-changes.js';
import type { AddColumnsOptions, ColumnChange, ColumnOptions, NewColumns } from './column-changes.js';
import { compact } from './compaction.js';
import type { CompactOptions } from './compaction.js';
import { writeNewTable } from './create-table.js';
import type { CreateTableOptions } from './create-table.js';
import { FileStorage } from './fs-storage.js';
import { createIndex, dropIndex, listIndexes } from './indexes.js';
import type { HudiIndex, IndexOptions } from './indexes.js';
import { maintain } from './maintenance.js';
import { openState } from './open.js';
import type { OpenOptions } from './open.js';
import { append, deletePartitions, deleteRows, overwrite, update, upsert } from './operations.js';
import type { AppendOptions, DeleteOptions, OverwriteOptions, UpdateOptions, UpsertOptions, WriteOptions } from './operations.js';
import type { TimeInput } from './read-options.js';
import { restore } from './restore.js';
import { deleteSavepoint, listSavepoints, savepoint } from './savepoints.js';
import type { HudiSavepoint, SavepointOptions } from './savepoints.js';
import type { BuilderRow, BuilderWriteRow, HudiRow, HudiWriteRow, Row } from './schema-builder.js';
import type { SchemaChange } from './schema-evolution.js';
import type { HudiStruct } from './schema.js';
import type { ServiceOptions } from './service.js';
import { takeSettings } from './settings.js';
import type { HudiStorage } from './storage.js';
import { HudiTableReader } from './table-read.js';
import type { TableState } from './table-read.js';
import type { RowSource } from './write-batch.js';
import type { Published, WriteContext } from './write-context.js';

/** Where a table is: a folder, a `file:` URL, or a storage such as `new S3Storage(…)`. */
export type TableLocation = string | URL | HudiStorage;

/** @internal */
export function storageFor(location: TableLocation): HudiStorage {
  return typeof location === 'string' || location instanceof URL ? new FileStorage(location) : location;
}

type Flat<T> = { [Key in keyof T]: T[Key] };
/** A row after a column got another name. Columns inside of others leave the type as it is. */
type Renamed<RowType, From extends string, To extends string> = From extends keyof RowType
  ? Flat<{ [Key in keyof RowType as Key extends From ? To : Key]: RowType[Key] }> : RowType;
type Without<RowType, Column extends string> = Column extends keyof RowType ? Flat<Omit<RowType, Column>> : RowType;
/** A row after columns were added, but for those inside of others. */
type With<RowType, Added> = Flat<RowType & { [Key in keyof Added as Key extends `${string}.${string}` ? never : Key]: Added[Key] }>;
type Of<RowType, Column extends string> = Column extends keyof RowType ? RowType[Column] : never;
/** A row after a column got a wider type, or may hold null. */
type Changed<RowType, Column extends string, Value, Nullable> = Column extends keyof RowType
  ? { [Key in keyof RowType]: Key extends Column ? Value | Extract<RowType[Key], null | undefined> | (Nullable extends true ? null : never) : RowType[Key] } : RowType;
type ChangedInput<WriteRow, Column extends string, Value, Nullable> = Nullable extends true
  ? Column extends keyof WriteRow ? Flat<Omit<WriteRow, Column> & { [Key in Column]?: Value | null | undefined }> : WriteRow
  : Changed<WriteRow, Column, Value, false>;

/** A Hudi table at one point of its timeline. Writes return a new object and leave this one as it is. */
export class HudiTable<RowType extends object = Row, WriteRow extends object = RowType> extends HudiTableReader<RowType> {
  /** @internal Types the rows that the table takes. */
  declare protected readonly _writeRow: WriteRow;

  private with(state: TableState): HudiTable<RowType, WriteRow> {return new HudiTable(state);}

  /** Runs a write and returns the table as it is then. */
  private async write(options: { readonly signal?: AbortSignal } | undefined, run: (context: WriteContext) => Promise<unknown>): Promise<HudiTable<RowType, WriteRow>> {
    const { snapshot: { storage }, merge, given, lock, uniqueKeys } = this._state;
    let published: Published | undefined;
    await run({ storage, merge, given, lock, uniqueKeys, onPublished: (state) => {published = state;} });
    // A service that runs as a part of the upkeep is a commit of its own.
    for (let next = published as Published | undefined; next; next = published) {
      published = undefined;
      await maintain(next);
    }
    return this.latest({ signal: options?.signal });
  }

  /** Adds rows in new files, without a look at the rows that are there. Takes streams of any length. */
  append(rows: RowSource<WriteRow>, options?: AppendOptions): Promise<HudiTable<RowType, WriteRow>> {
    return this.write(options, (context) => append(context, rows, options));
  }

  /** Adds rows, and replaces those with the same key. Of several rows with one key, the table's ordering decides which one stays. */
  upsert(rows: RowSource<WriteRow>, options?: UpsertOptions<WriteRow>): Promise<HudiTable<RowType, WriteRow>> {
    return this.write(options, (context) => upsert(context, rows, options));
  }

  /** Changes some columns of the rows that match. */
  update(options: UpdateOptions<RowType, WriteRow>): Promise<HudiTable<RowType, WriteRow>> {
    return this.write(options, (context) => update(context, options as unknown as UpdateOptions));
  }

  /** Deletes the rows that match, or those with the given keys. */
  delete(options: DeleteOptions<RowType>): Promise<HudiTable<RowType, WriteRow>> {
    return this.write(options, (context) => deleteRows(context, options as DeleteOptions));
  }

  /** Replaces the rows of the table, or of the partitions that the new rows belong to. */
  overwrite(rows: RowSource<WriteRow>, options?: OverwriteOptions): Promise<HudiTable<RowType, WriteRow>> {
    return this.write(options, (context) => overwrite(context, rows, options));
  }

  /** Deletes all rows of some partitions, which are given as folder names such as `2025/01`, or as objects with the partition columns. */
  deletePartitions(partitions: Iterable<string | Partial<WriteRow>>, options?: WriteOptions): Promise<HudiTable<RowType, WriteRow>> {
    return this.write(options, (context) => deletePartitions(context, partitions, options));
  }

  /** Merges the log files of a merge-on-read table into new base files, which makes reads faster. */
  compact(options?: CompactOptions<WriteRow>): Promise<HudiTable<RowType, WriteRow>> {
    return this.write(options, (context) => compact(context, options as CompactOptions));
  }

  /** Removes older files that no reader needs any more. Writes do this on their own, unless `hoodie.clean.automatic` is false. */
  clean(options?: CleanOptions): Promise<HudiTable<RowType, WriteRow>> {
    return this.write(options, (context) => clean(context, options));
  }

  /** Keeps the files of a commit until the savepoint is deleted, so that the table can be read and restored as it is now. */
  savepoint(options?: SavepointOptions): Promise<HudiTable<RowType, WriteRow>> {
    return this.write(options, (context) => savepoint(context, options));
  }

  /** The savepoints of the table, oldest first. */
  savepoints({ signal }: { readonly signal?: AbortSignal | undefined } = {}): Promise<HudiSavepoint[]> {
    return listSavepoints(this._state.snapshot.timeline, signal);
  }

  /** Deletes a savepoint, which is given by its instant. Its files go with the next clean. */
  deleteSavepoint(instant: TimeInput, options?: ServiceOptions): Promise<HudiTable<RowType, WriteRow>> {
    return this.write(options, (context) => deleteSavepoint(context, instant, options));
  }

  /**
   * Takes the table back to an earlier time, and every later commit with it. Give it an instant, such as that of a savepoint, or a
   * time. The commits are gone for good, so `asOf` is the way to look at an earlier state.
   */
  restore(to: TimeInput, options?: ServiceOptions): Promise<HudiTable<RowType, WriteRow>> {
    return this.write(options, (context) => restore(context, to, options));
  }

  /**
   * Builds an index from the rows that are there. All later writes keep it up to date. Writers can go on in the meantime, and wait for the
   * last part of it.
   */
  createIndex(options: IndexOptions<keyof WriteRow & string>): Promise<HudiTable<RowType, WriteRow>> {
    return this.write(options, (context) => createIndex(context, options));
  }

  /** Deletes an index, which is given by the name that {@link indexes} has for it, or by its type. */
  dropIndex(name: string, options?: ServiceOptions): Promise<HudiTable<RowType, WriteRow>> {
    return this.write(options, (context) => dropIndex(context, name, options));
  }

  /** The indexes of the table. */
  indexes({ signal }: { readonly signal?: AbortSignal | undefined } = {}): Promise<HudiIndex[]> {
    return listIndexes(this._state.snapshot, signal);
  }

  private async alter<Out extends object, In extends object>(changes: readonly SchemaChange[], options: ColumnOptions | undefined): Promise<HudiTable<Out, In>> {
    return await this.write(options, (context) => changeColumns(context, changes, options)) as unknown as HudiTable<Out, In>;
  }

  /** Adds nullable columns. A name such as `address.zip` adds one to a struct. */
  async addColumns<const Added extends NewColumns>(
    columns: Added, options?: AddColumnsOptions,
  ): Promise<HudiTable<With<RowType, BuilderRow<Added>>, With<WriteRow, BuilderWriteRow<Added>>>> {
    return this.alter(addedColumns(columns, options?.position), options);
  }

  /** Takes a column out of the table. Its values stay in the files until these are written anew. */
  async dropColumn<const Column extends string>(column: Column | keyof RowType & string, options?: ColumnOptions): Promise<HudiTable<Without<RowType, Column>, Without<WriteRow, Column>>> {
    return this.alter([{ op: 'drop', column }], options);
  }

  /** Gives a column another name, without a change to any file. For a column of a struct, `name` is the last part of its new path. */
  async renameColumn<const Column extends string, const Name extends string>(
    column: Column | keyof RowType & string, name: Name, options?: ColumnOptions,
  ): Promise<HudiTable<Renamed<RowType, Column, Name>, Renamed<WriteRow, Column, Name>>> {
    return this.alter([{ op: 'rename', column, name }], options);
  }

  /** Widens the type of a column, lets it hold null, moves it, or describes it. */
  async changeColumn<const Column extends string, Value = Of<RowType, Column>, Input = Of<WriteRow, Column>, const Nullable extends boolean = false>(
    column: Column | keyof RowType & string, change: ColumnChange<Value, Input, Nullable>,
  ): Promise<HudiTable<Changed<RowType, Column, Value, Nullable>, ChangedInput<WriteRow, Column, Input, Nullable>>> {
    return this.alter(changedColumn(column, change), change);
  }

  /** Joins small files into bigger ones, and sorts rows by columns that filters use. */
  cluster(options?: ClusterOptions<WriteRow>): Promise<HudiTable<RowType, WriteRow>> {
    return this.write(options, (context) => cluster(context, options as ClusterOptions));
  }

  /** The table as it is now, with the commits that others made since this object was opened. */
  async latest({ signal }: { readonly signal?: AbortSignal | undefined } = {}): Promise<HudiTable<RowType, WriteRow>> {
    return this.with(await this._latestState(signal));
  }

  /** The table as it was at an earlier time. */
  async asOf(time: TimeInput, { signal }: { readonly signal?: AbortSignal } = {}): Promise<HudiTable<RowType, WriteRow>> {
    return this.with(await this._stateAt(time, signal));
  }
}

/** Opens a table. Pass a schema to get typed rows. */
export async function openTable<Schema extends HudiStruct = HudiStruct>(
  location: TableLocation, options?: OpenOptions<Schema>,
): Promise<HudiTable<HudiRow<Schema>, HudiWriteRow<Schema>>> {
  return new HudiTable(await openState(storageFor(location), options as OpenOptions));
}

/** Creates an empty table. */
export async function createTable<const Schema extends HudiStruct>(
  location: TableLocation, schema: Schema, options: CreateTableOptions<Schema> = {},
): Promise<HudiTable<HudiRow<Schema>, HudiWriteRow<Schema>>> {
  const storage = storageFor(location);
  await writeNewTable(storage, schema, options as CreateTableOptions);
  const { merge, lock, uniqueKeys, signal } = options as CreateTableOptions;
  const given = Object.fromEntries(takeSettings(options));
  return new HudiTable(await openState(storage, { ...given, ...(merge && { merge }), ...(lock && { lock }), ...(uniqueKeys && { uniqueKeys }), ...(signal && { signal }) }));
}
