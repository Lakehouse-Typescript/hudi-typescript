import { openState } from './open.js';
import type { OpenOptions } from './open.js';
import type { TimeInput } from './read-options.js';
import type { HudiRow, Row } from './schema-builder.js';
import type { HudiStruct } from './schema.js';
import type { HudiStorage } from './storage.js';
import { HudiTableReader } from './table-read.js';

/** How to open a table for reading. */
export interface BrowserOpenOptions<Schema extends HudiStruct = HudiStruct>
  extends Pick<OpenOptions<Schema>, 'schema' | 'asOf' | 'merge' | 'uniqueKeys' | 'metadataTable' | 'signal'> {
  /** Where the files are that the table was bootstrapped from. */
  readonly bootstrapSource?: HudiStorage;
}

/** A Hudi table at one point of its timeline, for reading. */
export class HudiTable<RowType extends object = Row> extends HudiTableReader<RowType> {
  /** The table as it is now, with the commits that others made since this object was opened. */
  async latest({ signal }: { readonly signal?: AbortSignal | undefined } = {}): Promise<HudiTable<RowType>> {
    return new HudiTable(await this._latestState(signal));
  }

  /** The table as it was at an earlier time. */
  async asOf(time: TimeInput, { signal }: { readonly signal?: AbortSignal } = {}): Promise<HudiTable<RowType>> {
    return new HudiTable(await this._stateAt(time, signal));
  }
}

/** Opens a table for reading. Pass a schema to get typed rows. */
export async function openTable<Schema extends HudiStruct = HudiStruct>(
  storage: HudiStorage, options?: BrowserOpenOptions<Schema>,
): Promise<HudiTable<HudiRow<Schema>>> {
  return new HudiTable(await openState(storage, options as unknown as OpenOptions));
}

export { inferSchema, s } from './schema-builder.js';
export type { HudiBlob, HudiRow, Row, SchemaNode, TypedSchema, VariantValue } from './schema-builder.js';
export type {
  HudiArray, HudiDecimal, HudiEnum, HudiField, HudiFixed, HudiMap, HudiPrimitive, HudiStruct, HudiType, HudiVector,
} from './schema.js';
export type { HudiTableType } from './table-config.js';
export type {
  ColumnarBatch, ColumnarScanOptions, KeyReadOptions, MetaColumn, ReadColumnName, ReadOptions, SelectedRow, TimeInput,
} from './read-options.js';
export type { ColumnCondition, Predicate, RowFilter } from './predicate.js';
export type { FunctionName } from './functions.js';
export type { RowKey } from './row-keys.js';
export type { RowMerge } from './scan.js';
export type { ChangeCommit, ChangeCursor, ChangePage, ChangePageOptions } from './change-page.js';
export type { ChangeOptions, RowChange } from './changes.js';
export type { HistoryOptions, HudiCommit } from './history.js';
export type { InstantAction } from './instant.js';
export { HttpStorage } from './http-storage.js';
export type { HttpConnectionOptions, HttpHeaders, HttpStorageLister, HttpStorageOptions } from './http-storage.js';
export { MemoryStorage } from './memory-storage.js';
export type { ByteRange, HudiStorage, StorageEntry, StorageStat } from './storage.js';
export { getHudiErrorCode, HudiError, UnsupportedHudiFeatureError } from './errors.js';
export type { HudiErrorCode } from './errors.js';
export { R2BindingStorage } from './r2-binding-storage.js';
export type { R2BindingObject, R2BindingObjectBody, R2BindingStorageOptions, R2BucketBinding } from './r2-binding-storage.js';
export type { HudiBaseFile } from './table-read.js';
