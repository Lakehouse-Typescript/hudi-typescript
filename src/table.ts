import { FileStorage } from './fs-storage.js';
import { openState } from './open.js';
import type { OpenOptions } from './open.js';
import type { TimeInput } from './read-options.js';
import type { HudiRow, HudiWriteRow, Row } from './schema-builder.js';
import type { HudiStruct } from './schema.js';
import type { HudiStorage } from './storage.js';
import { HudiTableReader } from './table-read.js';
import type { TableState } from './table-read.js';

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

  /** The table as it is now, with the commits that others made since this object was opened. */
  async latest({ signal }: { readonly signal?: AbortSignal } = {}): Promise<HudiTable<RowType, WriteRow>> {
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
