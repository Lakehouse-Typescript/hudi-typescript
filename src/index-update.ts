import { isBootstrapped, isSkeleton } from './bootstrap.js';
import { changedSummary, unknownSummary } from './column-range.js';
import { columnsToIndex, columnStatsDefinition, droppedStats, fromColumnStats, indexedFields, isComparable, joinSummaries, toColumnStats } from './column-stats.js';
import type { StatsVersion } from './column-stats.js';
import { statFileName } from './conflicts.js';
import { statsVersion } from './create-table.js';
import type { Draft, MovedColumn, WrittenFile } from './draft.js';
import { corrupt, UnsupportedHudiFeatureError } from './errors.js';
import { parseDataFile } from './file-names.js';
import type { BaseFile, LogFile } from './file-names.js';
import { filesOf, groupKey } from './file-view.js';
import type { IndexDefinitions } from './index-definitions.js';
import type { ColumnStats, MetadataRecord } from './metadata-record.js';
import { bloomFilterKey, columnStatsKey, instantMillis, MetadataKind, partitionName, partitionStatsKey } from './metadata-record.js';
import { MetadataPartition } from './metadata-table.js';
import type { MetadataTable } from './metadata-table.js';
import { fileListRecords } from './metadata-write.js';
import type { IndexChanges } from './metadata-write.js';
import type { ColumnSummary } from './parquet-write.js';
import { fieldOf, sameType } from './schema.js';
import type { HudiField, HudiStruct } from './schema.js';
import type { Settings } from './settings.js';
import type { Snapshot } from './snapshot.js';
import type { TableConfig } from './table-config.js';
import { encodeUtf8 } from './text.js';

const maintained: ReadonlySet<string> = new Set([
  MetadataPartition.files, MetadataPartition.columnStats, MetadataPartition.partitionStats, MetadataPartition.bloomFilters, MetadataPartition.recordIndex,
]);
const isMaintained = (name: string): boolean =>
  maintained.has(name) || name.startsWith(MetadataPartition.secondaryIndex) || name.startsWith(MetadataPartition.expressionIndex);

/** @internal Rejects a table with an index that writes would leave behind. */
export function checkIndexes(config: TableConfig): void {
  const unknown = config.writtenMetadataPartitions.filter((name) => !isMaintained(name));
  if (unknown.length > 0) {throw new UnsupportedHudiFeatureError(`Writes cannot keep the index ${unknown.join(', ')} up to date`);}
}

/** @internal The columns that a table keeps statistics of. */
export function statisticsFields(config: TableConfig, schema: HudiStruct, definitions: IndexDefinitions, settings: Settings): HudiField[] {
  if (!config.writtenMetadataPartitions.includes(MetadataPartition.columnStats)) {return [];}
  const version = statsVersion(config, definitions);
  const definition = definitions.get(MetadataPartition.columnStats);
  const names = definition && definition.sourceFields.length > 0 ? definition.sourceFields : columnsToIndex(schema, config.metaFields, version, settings.get);
  return indexedFields(schema, names, version);
}

/** @internal The definitions with the statistics columns that a table gains, loses or renames with a new schema. */
export function withSchema(
  definitions: IndexDefinitions, config: TableConfig, before: HudiStruct, schema: HudiStruct, settings: Settings, moved: readonly MovedColumn[] = [],
): IndexDefinitions {
  const definition = definitions.get(MetadataPartition.columnStats);
  if (!definition) {return definitions;}
  const version = statsVersion(config, definitions);
  const isOld = new Set(before.fields.map(({ name }) => name));
  const added = columnsToIndex(schema, false, version, settings.get).filter((name) => !isOld.has(name));
  const renamed = new Map(moved.flatMap(({ field, source }) => source ? [[source.name, field.name] as const] : []));
  const kept = indexedFields(schema, definition.sourceFields.map((name) => renamed.get(name) ?? name), version).map(({ name }) => name);
  return definitions.with(columnStatsDefinition([...kept, ...added.filter((name) => !kept.includes(name))], version));
}

/**
 * @internal Definitions that fit the table before and after a change of its columns, because a writer can die between the two. Columns
 * that the table does not have are ignored.
 */
export function withEither(before: IndexDefinitions, after: IndexDefinitions): IndexDefinitions {
  const [old, next] = [before.get(MetadataPartition.columnStats), after.get(MetadataPartition.columnStats)];
  return old && next ? after.with({ ...next, sourceFields: [...new Set([...old.sourceFields, ...next.sourceFields])] }) : after;
}

/** @internal What a commit needs to know to bring the metadata table up to date. */
export interface IndexUpdate {
  readonly instant: string;
  readonly draft: Draft;
  /** The table right before the commit. */
  readonly now: Snapshot;
  readonly metadata: MetadataTable;
  /** The columns that statistics are kept of. */
  readonly fields: readonly HudiField[];
  /** What such a column was when the writer began, if others changed columns since. Undefined for one that is new. */
  readonly sourceOf: (field: HudiField) => HudiField | undefined;
  readonly definitions: IndexDefinitions;
}

/** @internal Whether a record index has file groups for each partition, which tells keys apart only within one. */
export async function splitsRecordIndex(definitions: IndexDefinitions, metadata: MetadataTable): Promise<boolean> {
  return definitions.get(MetadataPartition.recordIndex)?.options.isPartitioned === 'true' || metadata.indexesRecordsByPartition();
}

/** @internal The rows that a commit adds to the metadata table. */
export async function indexChanges(update: IndexUpdate): Promise<IndexChanges[]> {
  const { now, draft, metadata } = update;
  const { config } = now;
  const changes: IndexChanges[] = [{ partition: MetadataPartition.files, records: fileRecords(draft) }];
  if (metadata.has(MetadataPartition.columnStats)) {changes.push({ partition: MetadataPartition.columnStats, records: columnRecords(update) });}
  if (metadata.has(MetadataPartition.partitionStats)) {
    const source: PartitionSource = {
      fields: update.fields, version: statsVersion(config, update.definitions), summaryOf: (file, field) => summaryOf(file, field, update.sourceOf(field)), keyOf: partitionStatsKey,
      storedStats: (files, columns) => now.statistics(metadata, files, columns),
      former: hasChangedTypes(now, update.fields) ? (partitions, columns) => metadata.partitionStats(partitions, columns) : undefined,
    };
    changes.push({ partition: MetadataPartition.partitionStats, records: await partitionRecords(update, source) });
  }
  if (metadata.has(MetadataPartition.bloomFilters)) {changes.push({ partition: MetadataPartition.bloomFilters, records: bloomRecords(update) });}
  if (metadata.has(MetadataPartition.recordIndex)) {changes.push(...await keyChanges(update, config));}
  return changes;
}

/** @internal The changes to the metadata table that go with the removal of files, by partition, and of whole partitions. */
export function removalChanges(
  files: ReadonlyMap<string, readonly string[]>, dropped: ReadonlySet<string>, metadata: MetadataTable, fields: readonly HudiField[], instant: string,
): IndexChanges[] {
  const changes: IndexChanges[] = [{
    partition: MetadataPartition.files, records: fileListRecords(new Map(Array.from(files, ([partition, names]) => [partition, new Map(names.map((name) => [name, undefined]))])), dropped),
  }];
  const named = [...files].flatMap(([partition, names]) => names.map((name) => ({ partition, name, file: parseDataFile(partition, name, 0) })));
  if (metadata.has(MetadataPartition.columnStats)) {
    const own = named.filter(({ file }) => file && !(file.kind === 'log' && file.cdc));
    changes.push({
      partition: MetadataPartition.columnStats, records: new Map(own.flatMap(({ partition, name }) => fields.map((field) =>
        [columnStatsKey(partition, name, field.name), { kind: MetadataKind.columnStats, stats: droppedStats(name, field.name) }] as const))),
    });
  }
  if (metadata.has(MetadataPartition.bloomFilters)) {
    changes.push({
      partition: MetadataPartition.bloomFilters, records: new Map(named.filter(({ file }) => file?.kind === 'base').map(({ partition, name }) =>
        [bloomFilterKey(partition, name), { kind: MetadataKind.bloomFilter, bloomFilter: { type: '', instant, bytes: new Uint8Array(), deleted: true } }] as const)),
    });
  }
  return changes;
}

/** Without a file the partitions are named all the same, as Hudi does for each commit. */
function fileRecords({ files }: Draft): Map<string, MetadataRecord> {
  const sizes = new Map<string, Map<string, number>>();
  for (const { stat } of files) {
    let own = sizes.get(stat.partitionPath);
    if (!own) {own = new Map(); sizes.set(stat.partitionPath, own);}
    own.set(statFileName(stat), stat.fileSizeInBytes);
    for (const [path, size] of stat.cdcStats ?? []) {own.set(statFileName({ path }), size);}
  }
  return fileListRecords(sizes);
}

/** Whether a column may have had another type before. */
function hasChangedTypes({ config, versions }: Snapshot, fields: readonly HudiField[]): boolean {
  const { createSchema } = config;
  return versions !== undefined || !createSchema || fields.some(({ name, type }) => {
    const first = fieldOf(createSchema, name);
    return first !== undefined && !sameType(first.type, type);
  });
}

function summaryOf({ columns, stat }: WrittenFile, { type }: HudiField, source: HudiField | undefined): ColumnSummary | undefined {
  if (!source) {return undefined;}
  const own = columns.get(source.name);
  if (own) {return changedSummary(own, source.type, type);}
  if (!stat.logFiles) {throw corrupt(`Nothing is known about the column ${source.name} of ${stat.path}`);}
  // A log file that only takes rows away has no values.
  return undefined;
}

function columnRecords({ draft, fields, now, sourceOf, definitions }: IndexUpdate): Map<string, MetadataRecord> {
  const version = statsVersion(now.config, definitions);
  const records = new Map<string, MetadataRecord>();
  for (const file of draft.files) {
    const { partitionPath } = file.stat;
    const name = statFileName(file.stat);
    for (const field of fields) {
      const summary = summaryOf(file, field, sourceOf(field));
      if (summary) {records.set(columnStatsKey(partitionPath, name, field.name), { kind: MetadataKind.columnStats, stats: toColumnStats(name, field, summary, version) });}
    }
  }
  return records;
}

/** Partitions with more statistics than this get wider bounds rather than exact ones. */
const exactLimit = 10_000;

/** @internal Where the statistics of partitions come from. */
export interface PartitionSource {
  readonly fields: readonly HudiField[];
  readonly version: StatsVersion;
  /** What a new file has in a column. Undefined for one without values. */
  readonly summaryOf: (file: WrittenFile, field: HudiField) => ColumnSummary | undefined;
  /** What older files have. */
  readonly storedStats: (files: readonly (BaseFile | LogFile)[], columns: readonly string[]) => ReturnType<MetadataTable['columnStats']>;
  /** What the table says about partitions before the commit, where a column may have had another type. */
  readonly former?: ((partitions: readonly string[], columns: readonly string[]) => ReturnType<MetadataTable['partitionStats']>) | undefined;
  readonly keyOf: (partition: string, column: string) => string;
}

/** @internal The statistics of the partitions that a commit changes. */
export async function partitionRecords(
  { draft, now }: Pick<IndexUpdate, 'draft' | 'now'>, { fields, version, summaryOf, storedStats, former, keyOf }: PartitionSource,
): Promise<Map<string, MetadataRecord>> {
  const files = new Map<string, WrittenFile[]>(Array.from(draft.replaced?.keys() ?? [], (partition) => [partition, []]));
  const gone = new Set([...draft.replaced ?? []].flatMap(([partition, ids]) => ids.map((id) => groupKey(partition, id))));
  const shrunk = new Set([...draft.replaced ?? []].filter(([, ids]) => ids.length > 0).map(([partition]) => partition));
  for (const file of draft.files) {
    const { partitionPath, fileId, prevBaseFile } = file.stat;
    const own = files.get(partitionPath);
    if (own) {own.push(file);} else {files.set(partitionPath, [file]);}
    if (prevBaseFile !== undefined) {
      if (!draft.compacts) {gone.add(groupKey(partitionPath, fileId));}
      shrunk.add(partitionPath);
    }
  }
  // Readers put records of a partition together, which takes bounds of one type.
  const replaced = new Set<string>();
  const stored = await former?.([...files.keys()], fields.map(({ name }) => name));
  for (const [partition, columns] of stored ?? []) {
    for (const field of fields) {
      const own = columns.get(field.name);
      if (own && !isComparable(field, own, version)) {shrunk.add(partition); replaced.add(keyOf(partition, field.name));}
    }
  }
  // Spark leaves the columns of source files out of the statistics, so older bounds cannot be trusted next to a skeleton file.
  if (isBootstrapped(now.timeline.config)) {
    for (const { partition, base } of await now.slices({ groups: await allGroups(now, files.keys()) })) {
      if (!base || !isSkeleton(now.timeline, base)) {continue;}
      shrunk.add(partition);
      for (const { name } of fields) {replaced.add(keyOf(partition, name));}
    }
  }
  const slices = shrunk.size === 0 ? [] : (await now.slices({ groups: await allGroups(now, shrunk) })).filter(({ partition, fileId }) => !gone.has(groupKey(partition, fileId)));
  const left = new Map<string, (BaseFile | LogFile)[]>(Array.from(shrunk, (partition) => [partition, []]));
  for (const slice of slices) {
    const compacted = draft.compacts?.get(groupKey(slice.partition, slice.fileId));
    left.get(slice.partition)?.push(...filesOf(slice).filter(({ name }) => !compacted?.has(name)));
  }
  const isExact = slices.length * fields.length <= exactLimit;
  const stats = isExact ? await storedStats([...left.values()].flat(), fields.map(({ name }) => name)) : undefined;
  const records = new Map<string, MetadataRecord>();
  const put = (partition: string, field: HudiField, value: ColumnStats): void => {
    records.set(keyOf(partition, field.name), { kind: MetadataKind.partitionStats, stats: value });
  };
  for (const [partition, written] of files) {
    const older = left.get(partition);
    const name = partitionName(partition);
    if (older?.length === 0 && written.length === 0) {
      for (const field of fields) {put(partition, field, droppedStats(name, field.name));}
      continue;
    }
    for (const field of fields) {
      const own = written.flatMap((file) => summaryOf(file, field) ?? []);
      const isReplaced = replaced.has(keyOf(partition, field.name));
      const others = older && (stats || isReplaced) ? older.map((file) => {
        const known = stats?.get(`${file.partition}/${file.name}`)?.get(field.name);
        return known && fromColumnStats(field, known) || (isReplaced ? unknownSummary(field.type) : undefined);
      }) : undefined;
      // Log files without rows have no statistics, and neither do files from before a column was there.
      const isTight = others !== undefined && others.every((summary) => summary !== undefined);
      const all = [...own, ...isTight ? others as ColumnSummary[] : []];
      const [first, ...rest] = all;
      if (first) {put(partition, field, toColumnStats(name, field, rest.reduce((sum, item) => joinSummaries(field, sum, item), first), version, isTight));}
    }
  }
  return records;
}

async function allGroups(snapshot: Snapshot, partitions: Iterable<string>): Promise<ReadonlyMap<string, ReadonlySet<string>>> {
  const wanted = [...partitions];
  const groups = new Map<string, Set<string>>(wanted.map((partition) => [partition, new Set()]));
  for (const { partition, fileId } of await snapshot.fileGroups(wanted)) {groups.get(partition)?.add(fileId);}
  return groups;
}

function bloomRecords({ draft, instant }: IndexUpdate): Map<string, MetadataRecord> {
  const records = new Map<string, MetadataRecord>();
  for (const { stat, bloomFilter } of draft.files) {
    if (!bloomFilter) {continue;}
    records.set(bloomFilterKey(stat.partitionPath, statFileName(stat)), {
      kind: MetadataKind.bloomFilter, bloomFilter: { type: bloomFilter.type, instant, bytes: encodeUtf8(bloomFilter.text), deleted: false },
    });
  }
  return records;
}

async function keyChanges({ draft: { added = [], removed = [] }, instant, metadata, definitions }: IndexUpdate, { zone }: TableConfig): Promise<IndexChanges[]> {
  const partition = MetadataPartition.recordIndex;
  const instantMs = instantMillis(instant, zone);
  const changes = new Map<string, { records: Map<string, MetadataRecord>; deleted: Set<string> }>();
  const byPartition = await splitsRecordIndex(definitions, metadata);
  const of = (dataPartition: string): { records: Map<string, MetadataRecord>; deleted: Set<string> } => {
    const name = byPartition ? dataPartition : '';
    let own = changes.get(name);
    if (!own) {own = { records: new Map(), deleted: new Set() }; changes.set(name, own);}
    return own;
  };
  for (const { partition: from, keys } of removed) {
    const { deleted } = of(from);
    for (const key of keys) {deleted.add(key);}
  }
  for (const { partition: to, fileId, keys } of added) {
    const { records, deleted } = of(to);
    for (const key of keys) {
      records.set(key, { kind: MetadataKind.recordIndex, location: { partition: to, fileId, instantMs } });
      deleted.delete(key);
    }
  }
  return Array.from(changes, ([dataPartition, change]) => ({ partition, ...change, ...(byPartition && { dataPartition }) }));
}
