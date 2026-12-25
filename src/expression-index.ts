import { keyFilter } from './base-file-write.js';
import type { BloomFilter } from './bloom-filter.js';
import { droppedStats, joinSummaries, summarizeColumn, toColumnStats } from './column-stats.js';
import type { StatsVersion } from './column-stats.js';
import type { Draft } from './draft.js';
import { statFileName } from './conflicts.js';
import { UnsupportedHudiFeatureError } from './errors.js';
import { parseDataFile } from './file-names.js';
import type { BaseFile, LogFile } from './file-names.js';
import { columnFunction, printedText } from './functions.js';
import { indexedColumn } from './index-definitions.js';
import type { IndexDefinition, IndexDefinitions } from './index-definitions.js';
import type { StoredInstant } from './instant.js';
import { partitionRecords } from './index-update.js';
import type { IndexUpdate } from './index-update.js';
import { bloomFilterKey, columnStatsKey, expressionPartitionKey, MetadataKind } from './metadata-record.js';
import type { MetadataRecord } from './metadata-record.js';
import { MetadataPartition } from './metadata-table.js';
import type { MetadataTable } from './metadata-table.js';
import type { IndexChanges } from './metadata-write.js';
import { columnPath, valueAt } from './ordering.js';
import { mapParallel } from './parallel.js';
import type { ColumnSummary } from './parquet-write.js';
import { sliceReader } from './scan.js';
import type { SliceSource } from './scan.js';
import { withMetaFields } from './schema.js';
import type { HudiField, HudiStruct } from './schema.js';
import type { Settings } from './settings.js';
import type { Snapshot } from './snapshot.js';
import type { TableConfig } from './table-config.js';
import { encodeUtf8 } from './text.js';

/** @internal An index of what a function makes of a column, with statistics or Bloom filters for each file. */
export interface ExpressionIndex {
  /** The partition of the metadata table that holds it. */
  readonly partition: string;
  readonly kind: 'statistics' | 'bloom';
  /** The column that values are read from. For one within a struct, that struct. */
  readonly source: HudiField;
  /** What the statistics are about: the name of the column with the type that the function gives. */
  readonly field: HudiField;
  readonly apply: (value: unknown) => unknown;
  readonly print: (value: unknown) => string;
  readonly newFilter: () => BloomFilter;
  readonly version: StatsVersion;
}

/** @internal What an index says about a file. Nothing for a file without rows. */
export type FileEntry = ColumnSummary | BloomFilter | undefined;

/** @internal Options of an index with Bloom filters, and the settings they stand for. */
export const filterOptions: Readonly<Record<string, string>> = {
  filtertype: 'hoodie.bloom.index.filter.type', numentries: 'hoodie.index.bloom.num_entries', fpp: 'hoodie.index.bloom.fpp',
  maxentries: 'hoodie.bloom.index.filter.dynamic.max.entries',
};

/** @internal The kind of an expression index. */
export function expressionKind({ name, type }: IndexDefinition): ExpressionIndex['kind'] {
  if (type !== MetadataPartition.columnStats && type !== MetadataPartition.bloomFilters) {throw new UnsupportedHudiFeatureError(`The index ${name} has the unknown type ${type}`);}
  return type === MetadataPartition.columnStats ? 'statistics' : 'bloom';
}

/** @internal */
export function expressionIndex(definition: IndexDefinition, columns: readonly HudiField[], settings: Settings): ExpressionIndex {
  const { name, options, version } = definition;
  const column = indexedColumn(definition);
  const source = columns.find((own) => own.name === column) ?? columns.find((own) => own.name === column.split('.')[0]);
  const path = source && columnPath([source], column);
  if (!path) {throw new UnsupportedHudiFeatureError(`The index ${name} is on the column ${column}, which the table does not have`);}
  const { type, apply } = columnFunction(definition.function, options, path.type, settings.get('spark.sql.session.timeZone'), column);
  const kind = expressionKind(definition);
  const filter = settings.with(new Map(Object.entries(filterOptions).flatMap(([option, key]) => options[option] === undefined ? [] : [[key, options[option]]])));
  return {
    partition: name, kind, source, field: { name: column, type, nullable: true },
    apply: (value) => {
      const own = path.path.length === 0 ? value : valueAt([value], path);
      return own === null || own === undefined ? null : apply(own);
    },
    print: kind === 'bloom' ? printedText(type, column) : String, newFilter: () => keyFilter(filter), version: version === 'V1' ? 1 : 2,
  };
}

/** @internal The expression indexes that writers of a table keep up to date. */
export function expressionIndexes(config: TableConfig, definitions: IndexDefinitions, columns: readonly HudiField[], settings: Settings): ExpressionIndex[] {
  return config.writtenMetadataPartitions.filter((name) => name.startsWith(MetadataPartition.expressionIndex))
    .map((name) => expressionIndex(definitions.require(name), columns, settings));
}

const noRows: ColumnSummary = { min: undefined, max: undefined, values: 0, nulls: 0, bytes: 0, uncompressedBytes: 0 };

/** @internal Reads a file for some indexes. */
export async function readExpressions(source: SliceSource, file: BaseFile | LogFile, indexes: readonly ExpressionIndex[], signal: AbortSignal | undefined): Promise<FileEntry[]> {
  const fields = [...new Set(indexes.map((index) => index.source))];
  const slots = indexes.map((index) => fields.indexOf(index.source));
  const found: FileEntry[] = indexes.map(({ kind, newFilter }) => file.kind === 'log' ? undefined : kind === 'bloom' ? newFilter() : noRows);
  for await (const { rows, columns } of sliceReader(source, fields, { merge: undefined, signal }).stored(file)) {
    for (const [index, { kind, field, apply, print, newFilter }] of indexes.entries()) {
      const values = columns[slots[index] as number];
      const results: unknown[] = Array(rows).fill(null);
      if (values) {for (let row = 0; row < rows; row++) {results[row] = apply(values[row]);}}
      if (kind === 'statistics') {
        const own = summarizeColumn(field, results);
        const known = found[index] as ColumnSummary | undefined;
        found[index] = known ? joinSummaries(field, known, own) : own;
        continue;
      }
      const filter = (found[index] ??= newFilter()) as BloomFilter;
      for (const result of results) {
        const text = result === null ? '' : print(result);
        // A filter cannot hold an empty text, and says so when asked for one.
        if (text !== '') {filter.add(text);}
      }
    }
  }
  return found.map((entry, index) => entry && indexes[index]?.kind === 'statistics' ? { ...entry as ColumnSummary, bytes: file.size, uncompressedBytes: 2 * file.size } : entry);
}

/** @internal The row of an expression index about one file. */
export function fileRecord(
  { field, kind, version }: ExpressionIndex, { partition, name }: { readonly partition: string; readonly name: string }, entry: NonNullable<FileEntry>, instant: string,
): readonly [string, MetadataRecord] {
  if (kind === 'statistics') {
    return [columnStatsKey(partition, name, field.name), { kind: MetadataKind.columnStats, stats: toColumnStats(name, field, entry as ColumnSummary, version) }];
  }
  const filter = entry as BloomFilter;
  return [bloomFilterKey(partition, name), {
    kind: MetadataKind.bloomFilter, bloomFilter: { type: filter.type, instant, bytes: encodeUtf8(filter.serialize()), deleted: false },
  }];
}

/** @internal Entries of the files of a commit, by path, for each expression index. */
export type ExpressionEntries = ReadonlyMap<ExpressionIndex, ReadonlyMap<string, FileEntry>>;

/** @internal Reads the files of a commit that is about to complete. */
export async function expressionEntries(
  { config, storage, timeline, versions, stored, until }: Snapshot, definitions: IndexDefinitions, draft: Draft, instant: string, settings: Settings, signal: AbortSignal | undefined,
): Promise<ExpressionEntries> {
  const schema: HudiStruct = draft.schema ? config.metaFields ? withMetaFields(draft.schema) : draft.schema : stored;
  const indexes = expressionIndexes(config, definitions, schema.fields, settings);
  if (indexes.length === 0) {return new Map();}
  const completed: StoredInstant = { time: instant, action: 'commit', state: 'completed', completionTime: instant, fileName: '' };
  const source: SliceSource = { config, storage, versions, until, stored: schema, timeline: timeline.with(completed) };
  const entries = await mapParallel(draft.files, 4, async ({ stat }) => {
    const file = parseDataFile(stat.partitionPath, statFileName(stat), stat.fileSizeInBytes);
    return [stat.path, file ? await readExpressions(source, file, indexes, signal) : []] as const;
  });
  return new Map(indexes.map((index, slot) => [index, new Map(entries.map(([path, own]) => [path, own[slot]]))]));
}

/** @internal The rows that a commit adds to expression indexes. */
export async function expressionChanges(entries: ExpressionEntries, update: Pick<IndexUpdate, 'draft' | 'now' | 'metadata' | 'instant'>): Promise<IndexChanges[]> {
  const { draft, metadata, instant } = update;
  const changes: IndexChanges[] = [];
  for (const [index, own] of entries) {
    const { partition, kind, field, version } = index;
    if (!metadata.has(partition)) {continue;}
    const records = new Map(draft.files.flatMap(({ stat }) => {
      const entry = own.get(stat.path);
      return entry ? [fileRecord(index, { partition: stat.partitionPath, name: statFileName(stat) }, entry, instant)] : [];
    }));
    if (kind === 'statistics') {
      const all = await partitionRecords(update, {
        fields: [field], version, summaryOf: ({ stat }) => own.get(stat.path) as ColumnSummary | undefined, keyOf: expressionPartitionKey,
        storedStats: (files, columns) => metadata.columnStats(files, columns, partition),
      });
      for (const [key, record] of all) {records.set(key, record);}
    }
    changes.push({ partition, records });
  }
  return changes;
}

/** @internal What expression indexes forget when files go away. */
export function expressionRemovals(files: ReadonlyMap<string, readonly string[]>, definitions: IndexDefinitions, metadata: MetadataTable, instant: string): IndexChanges[] {
  const all = [...files].flatMap(([partition, names]) => names.map((name) => ({ partition, name, file: parseDataFile(partition, name, 0) })))
    .filter(({ file }) => file && !(file.kind === 'log' && file.cdc));
  return metadata.partitions.filter((name) => name.startsWith(MetadataPartition.expressionIndex)).map((index) => {
    const definition = definitions.require(index);
    const column = indexedColumn(definition);
    const isBloom = expressionKind(definition) === 'bloom';
    return {
      partition: index, records: new Map(all.map(({ partition, name }): readonly [string, MetadataRecord] => isBloom
        ? [bloomFilterKey(partition, name), { kind: MetadataKind.bloomFilter, bloomFilter: { type: '', instant, bytes: new Uint8Array(), deleted: true } }]
        : [columnStatsKey(partition, name, column), { kind: MetadataKind.columnStats, stats: droppedStats(name, column) }])),
    };
  });
}
