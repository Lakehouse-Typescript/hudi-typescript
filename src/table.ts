import { clean } from './cleaning.js';
import type { CleanOptions } from './cleaning.js';
import { cluster } from './clustering.js';
import type { ClusterOptions } from './clustering.js';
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
import type { HudiRow, HudiWriteRow, Row } from './schema-builder.js';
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
