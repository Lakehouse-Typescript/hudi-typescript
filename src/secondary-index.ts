import type { Draft } from './draft.js';
import { UnsupportedHudiFeatureError } from './errors.js';
import { statFileName } from './conflicts.js';
import { parseDataFile } from './file-names.js';
import { groupKey } from './file-view.js';
import type { FileSlice } from './file-view.js';
import { indexText } from './functions.js';
import { indexedColumn } from './index-definitions.js';
import type { IndexDefinition, IndexDefinitions } from './index-definitions.js';
import type { StoredInstant } from './instant.js';
import { MetadataKind, secondaryKey, splitSecondaryKey } from './metadata-record.js';
import type { MetadataRecord } from './metadata-record.js';
import { MetadataPartition } from './metadata-table.js';
import type { IndexChanges } from './metadata-write.js';
import { columnPath, valueAt } from './ordering.js';
import { mapParallel } from './parallel.js';
import type { ColumnVector } from './parquet-read.js';
import type { RowMerge, SliceSource } from './scan.js';
import { describeType, fieldOf, withMetaFields } from './schema.js';
import type { HudiField, HudiStruct } from './schema.js';
import type { Snapshot } from './snapshot.js';
import type { TableConfig } from './table-config.js';
import { keyedRows } from './tagging.js';

/** @internal An index that leads from the values of a column to the keys of the rows that have them. */
export interface SecondaryIndex {
  /** The partition of the metadata table that holds it. */
  readonly partition: string;
  /** The column that values are read from. For one within a struct, that struct. */
  readonly field: HudiField;
  /** The entry of a row. */
  readonly entry: (value: unknown, key: string) => string;
  /** The part of an entry that decides about its file group. */
  readonly shardKey: ((entry: string) => string) | undefined;
}

/** @internal Every entry says the same: that it is there. */
export const secondaryEntry: MetadataRecord = { kind: MetadataKind.secondaryIndex, secondary: { deleted: false } };

/** @internal */
export function secondaryIndex(definition: IndexDefinition, columns: readonly HudiField[]): SecondaryIndex {
  const { name, version } = definition;
  const column = indexedColumn(definition);
  const field = columns.find((own) => own.name === column) ?? columns.find((own) => own.name === column.split('.')[0]);
  const path = field && columnPath([field], column);
  if (!path) {throw new UnsupportedHudiFeatureError(`The index ${name} is on the column ${column}, which the table does not have`);}
  const text = indexText(path.type);
  if (!text) {throw new UnsupportedHudiFeatureError(`A secondary index cannot be on the column ${column} of type ${describeType(path.type)}`);}
  return {
    partition: name, field,
    entry: (value, key) => {
      const own = path.path.length === 0 ? value : valueAt([value], path);
      return secondaryKey(own === null || own === undefined ? null : text(own), key);
    },
    shardKey: version === 'V1' ? undefined : (entry) => splitSecondaryKey(entry).prefix,
  };
}

/** @internal The secondary indexes that writers of a table keep up to date. */
export function secondaryIndexes(config: TableConfig, definitions: IndexDefinitions, columns: readonly HudiField[]): SecondaryIndex[] {
  return config.writtenMetadataPartitions.filter((name) => name.startsWith(MetadataPartition.secondaryIndex))
    .map((name) => secondaryIndex(definitions.require(name), columns));
}

/** @internal Reads the entries that a slice's rows have in some indexes, and gives each to `take` with the position of its index. */
export async function readEntries(
  source: SliceSource, slice: FileSlice, indexes: readonly SecondaryIndex[], merge: RowMerge | undefined, signal: AbortSignal | undefined,
  take: (index: number, entry: string) => void,
): Promise<void> {
  const fields = [...new Set(indexes.map(({ field }) => field))];
  const slots = indexes.map(({ field }) => fields.indexOf(field));
  for await (const { keys, columns } of keyedRows(source, slice, fields, merge, signal)) {
    for (const [index, { entry }] of indexes.entries()) {
      const values = columns[slots[index] as number] as ColumnVector;
      for (let row = 0; row < keys.length; row++) {take(index, entry(values[row], keys[row] as string));}
    }
  }
}

/** The slices that a commit changes, as they are after it. */
function slicesAfter({ files }: Draft, before: ReadonlyMap<string, FileSlice>, instant: string): Map<string, FileSlice> {
  const slices = new Map<string, FileSlice>();
  for (const { stat } of files) {
    const { partitionPath: partition, fileId } = stat;
    const key = groupKey(partition, fileId);
    const file = parseDataFile(partition, statFileName(stat), stat.fileSizeInBytes);
    if (!file || file.kind === 'log' && file.cdc) {continue;}
    const known = slices.get(key) ?? before.get(key);
    slices.set(key, file.kind === 'base' ? { partition, fileId, instant, base: file, logs: [] }
      : known ? { ...known, logs: [...known.logs, file] } : { partition, fileId, instant, logs: [file] });
  }
  return slices;
}

/**
 * @internal What a commit changes in the secondary indexes. Reads the rows of all file groups that it touches, before and after, as a
 * commit does not know the older values of the rows that it changes.
 */
export async function secondaryChanges(
  snapshot: Snapshot, definitions: IndexDefinitions, draft: Draft, instant: string, merge: RowMerge | undefined, signal: AbortSignal | undefined,
): Promise<IndexChanges[]> {
  const { config, timeline, stored, storage, versions, until } = snapshot;
  const indexes = secondaryIndexes(config, definitions, stored.fields);
  if (indexes.length === 0) {return [];}
  const touched = new Map<string, Set<string>>();
  const touch = (partition: string, fileId: string): void => {
    const own = touched.get(partition);
    if (own) {own.add(fileId);} else {touched.set(partition, new Set([fileId]));}
  };
  for (const { stat } of draft.files) {touch(stat.partitionPath, stat.fileId);}
  for (const [partition, ids] of draft.replaced ?? []) {for (const id of ids) {touch(partition, id);}}
  const before = new Map((await snapshot.slices({ groups: touched, signal })).map((slice) => [groupKey(slice.partition, slice.fileId), slice]));
  const after = slicesAfter(draft, before, instant);
  const completed: StoredInstant = { time: instant, action: 'commit', state: 'completed', completionTime: instant, fileName: '' };
  const schema: HudiStruct = draft.schema ? config.metaFields ? withMetaFields(draft.schema) : draft.schema : stored;
  const next: SliceSource = { config, storage, versions, until, stored: schema, timeline: timeline.with(completed) };
  const later = secondaryIndexes(config, definitions, schema.fields);
  const changes = indexes.map(({ partition, shardKey }) => ({ partition, shardKey, records: new Map<string, MetadataRecord>(), deleted: new Set<string>() }));
  await mapParallel([...new Set([...before.keys(), ...after.keys()])], 4, async (key) => {
    const [old, now] = [before.get(key), after.get(key)];
    const known = indexes.map(() => new Set<string>());
    if (old) {await readEntries(snapshot, old, indexes, merge, signal, (index, entry) => {known[index]?.add(entry);});}
    if (now) {
      await readEntries(next, now, later, merge, signal, (index, entry) => {
        if (!known[index]?.delete(entry)) {changes[index]?.records.set(entry, secondaryEntry);}
      });
    }
    for (const [index, gone] of known.entries()) {for (const entry of gone) {changes[index]?.deleted.add(entry);}}
  });
  // A row that moved to another file group is still there.
  for (const { records, deleted } of changes) {for (const entry of records.keys()) {deleted.delete(entry);}}
  return changes.filter(({ records, deleted }) => records.size > 0 || deleted.size > 0);
}

/** @internal Whether the table still has the column of an index. */
export function hasColumn(schema: HudiStruct, column: string): boolean {
  return fieldOf(schema, column) !== undefined || columnPath(schema.fields, column) !== undefined;
}
