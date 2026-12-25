import { invalid } from './errors.js';
import type { HudiLockProvider } from './locks.js';
import { toInstantTime } from './instant.js';
import { afterRestore } from './pending-restore.js';
import type { TimeInput } from './read-options.js';
import type { RowMerge } from './scan.js';
import type { HudiRow, Row } from './schema-builder.js';
import { describeType, fieldOf, sameType } from './schema.js';
import type { HudiStruct } from './schema.js';
import { Settings, takeSettings } from './settings.js';
import type { HudiSettings } from './settings.js';
import type { HudiStorage, TableLocation } from './storage.js';
import { withSource } from './sub-storage.js';
import { Snapshot } from './snapshot.js';
import { checkReadable, noTable, readTableConfig } from './table-config.js';
import type { TableState } from './table-read.js';
import { loadTimeline } from './timeline.js';

/** How to open a table. Settings of Hudi go in by their own names and hold for all writes through the object. */
export interface OpenOptions<Schema extends HudiStruct = HudiStruct> extends HudiSettings {
  /** Types the rows, and is checked against the table: every column has to be there with its type. */
  readonly schema?: Schema;
  /** Opens the table as it was at this time. */
  readonly asOf?: TimeInput;
  /** Merges rows with the same key in tables that ask for a merge function of their own. */
  readonly merge?: RowMerge<HudiRow<Schema> & Row>;
  /**
   * Says that no two rows have the same key. Filters on key columns, and on columns with a secondary index, then go through the indexes,
   * which know one row of each key. It holds for tables that only get rows by `upsert`, or by `append` with `duplicates` set.
   */
  readonly uniqueKeys?: boolean;
  /**
   * Where the files are that the table was bootstrapped from, if they have moved since, or if the storage of the table cannot reach them.
   * The folders below it have to be the same.
   */
  readonly bootstrapSource?: TableLocation;
  /** False to list folders even if the table has a metadata table. */
  readonly metadataTable?: boolean;
  /** Keeps writers apart in a way of your own. By default a lock file in the table does. */
  readonly lock?: HudiLockProvider;
  readonly signal?: AbortSignal;
}

/** @internal Checks that rows of a table have the type that a schema gives them. */
export function checkRowSchema(table: HudiStruct, expected: HudiStruct): void {
  for (const { name, type, nullable } of expected.fields) {
    const field = fieldOf(table, name);
    if (!field) {throw invalid(`The table has no column ${JSON.stringify(name)}`);}
    if (!sameType(field.type, type)) {
      throw invalid(`Column ${name} is ${describeType(field.type)} in the table and ${describeType(type)} in the schema`);
    }
    if (field.nullable && !nullable) {throw invalid(`Column ${name} can be null in the table and not in the schema`);}
  }
}

function onlyStorage(location: TableLocation): HudiStorage {
  if (typeof location === 'string' || location instanceof URL) {throw invalid(`A storage is needed for ${String(location)}`);}
  return location;
}

/** @internal `storageOf` makes a storage of a path, where there is a file system. */
export async function openState(
  location: HudiStorage, { schema, asOf, merge, bootstrapSource, metadataTable, uniqueKeys, lock, signal, ...settings }: OpenOptions = {},
  storageOf: (location: TableLocation) => HudiStorage = onlyStorage,
): Promise<TableState> {
  const storage = bootstrapSource === undefined ? location : withSource(location, storageOf(bootstrapSource));
  const config = await readTableConfig(storage, signal);
  if (!config) {throw noTable(storage.location);}
  checkReadable(config, storage.location);
  const stored = await loadTimeline(storage, config, signal);
  const restored = await afterRestore(stored, signal);
  const latest = await Snapshot.at(restored ?? stored, { metadata: restored ? false : metadataTable, signal });
  const snapshot = asOf === undefined ? latest : await latest.before(toInstantTime(asOf, config.zone), signal);
  if (schema) {checkRowSchema(snapshot.schema, schema);}
  const given = takeSettings(settings);
  // Finds settings that contradict the table before anything is written.
  void new Settings(config, given);
  return { snapshot, merge: merge as RowMerge | undefined, given, lock, uniqueKeys };
}
