import { parseBloomFilter } from './bloom-filter.js';
import { instantDetails } from './commit-metadata.js';
import { joinRanges, statsRange } from './column-range.js';
import { HudiError } from './errors.js';
import { parseDataFile } from './file-names.js';
import type { BaseFile, LogFile } from './file-names.js';
import { fileGroups, filesOf, listDataFiles, listPartitions, pendingCompactions, replacedGroups, visibleSlices } from './file-view.js';
import type { FileGroup, FileSlice } from './file-view.js';
import { afterRestore } from './pending-restore.js';
import { resultRanges } from './result-ranges.js';
import type { FileRanges } from './result-ranges.js';
import type { ColumnStats } from './metadata-record.js';
import { MetadataPartition, MetadataTable } from './metadata-table.js';
import { comparator } from './ordering.js';
import { mapParallel } from './parallel.js';
import { NULL_PARTITION, partitionTexts } from './partition-path.js';
import type { Condition, RangeOf, ValueRange } from './predicate.js';
import { SchemaVersions } from './schema-evolution.js';
import { fieldOf, kindOf, sameType, withMetaFields } from './schema.js';
import type { HudiStruct, HudiType } from './schema.js';
import type { HudiStorage } from './storage.js';
import { checkReadable, noTable, readTableConfig } from './table-config.js';
import type { TableConfig } from './table-config.js';
import { tableSchema } from './table-schema.js';
import { decodeUtf8, entriesOf, isRecord } from './text.js';
import { loadTimeline } from './timeline.js';
import type { Timeline } from './timeline.js';
import { parseDate } from './values.js';

/** @internal Later than any instant. */
export const END_OF_TIME = '99999999999999999';

/** @internal */
export interface SnapshotOptions {
  /** The table as it was at this instant. */
  readonly until?: string | undefined;
  /** False to list the storage even if the table has a metadata table. */
  readonly metadata?: boolean | undefined;
  readonly signal?: AbortSignal | undefined;
}

/** @internal */
export interface SliceQuery {
  readonly condition?: Condition | undefined;
  /** The only record keys that rows can have for which the condition holds. */
  readonly keys?: readonly string[] | undefined;
  readonly baseOnly?: boolean | undefined;
  /** Only these file groups, by partition. */
  readonly groups?: FileIds | undefined;
  readonly signal?: AbortSignal | undefined;
}

/** @internal Names of file groups, by partition. */
export type FileIds = ReadonlyMap<string, ReadonlySet<string>>;

const emptySchema: HudiStruct = { type: 'struct', fields: [] };

/** @internal What a table looked like at one point of its timeline. */
export class Snapshot {
  private readonly groups: Map<string, Promise<readonly FileGroup[]>>;
  private allPartitions: Promise<readonly string[]> | undefined;
  private changes: Promise<{
    readonly replaced: Awaited<ReturnType<typeof replacedGroups>>;
    readonly compactions: Awaited<ReturnType<typeof pendingCompactions>>;
  }> | undefined;
  /** All columns that rows are stored with. */
  readonly stored: HudiStruct;

  private constructor(
    readonly storage: HudiStorage, readonly timeline: Timeline, readonly until: string, readonly schema: HudiStruct,
    readonly versions: SchemaVersions | undefined, readonly metadata: MetadataTable | undefined, readonly usesMetadata: boolean, later?: Snapshot,
  ) {
    this.groups = later?.groups ?? new Map();
    this.allPartitions = later?.allPartitions;
    this.changes = later?.changes;
    this.stored = timeline.config.metaFields ? withMetaFields(schema) : schema;
  }

  static async load(storage: HudiStorage, { until, metadata = true, signal }: SnapshotOptions = {}): Promise<Snapshot> {
    const config = await readTableConfig(storage, signal);
    if (!config) {throw noTable(storage.location);}
    checkReadable(config, storage.location);
    const timeline = await loadTimeline(storage, config, signal);
    const restored = await afterRestore(timeline, signal);
    return Snapshot.at(restored ?? timeline, { until, metadata: metadata && !restored, signal });
  }

  static async at(timeline: Timeline, { until, metadata = true, signal }: SnapshotOptions = {}): Promise<Snapshot> {
    const [schema, versions, index] = await Promise.all([
      tableSchema(timeline, until, signal), SchemaVersions.load(timeline, until, signal),
      metadata ? MetadataTable.open(timeline, signal) : undefined,
    ]);
    return new Snapshot(timeline.storage, timeline, until ?? END_OF_TIME, schema ?? emptySchema, versions, index, metadata);
  }

  /** The same table at an earlier instant, with the schema that it had then. */
  async before(until: string, signal?: AbortSignal): Promise<Snapshot> {
    const { storage, timeline, metadata } = this;
    if (!timeline.commits.some(({ time }) => time <= until) && (until >= timeline.start || (await timeline.archived()).length === 0)) {
      throw new HudiError('SNAPSHOT_UNAVAILABLE', `The table's first commit is after ${until}`);
    }
    const [schema, versions] = await Promise.all([tableSchema(timeline, until, signal), SchemaVersions.load(timeline, until, signal)]);
    return new Snapshot(storage, timeline, until, schema ?? emptySchema, versions, metadata, this.usesMetadata, this);
  }

  /** The rows of this snapshot in the schema that the table had at an instant before. */
  async inSchemaOf(instant: string, signal?: AbortSignal): Promise<Snapshot> {
    const { storage, timeline, metadata, until } = this;
    if (!timeline.commits.some(({ time }) => time > instant)) {return this;}
    const [schema, versions] = await Promise.all([tableSchema(timeline, instant, signal), SchemaVersions.load(timeline, instant, signal)]);
    return new Snapshot(storage, timeline, until, schema ?? emptySchema, versions, metadata, this.usesMetadata, this);
  }

  /** The rows at an instant before, in the schema of this snapshot. */
  rowsBefore(until: string): Snapshot {
    const { storage, timeline, schema, versions, metadata } = this;
    return new Snapshot(storage, timeline, until, schema, versions, metadata, this.usesMetadata, this);
  }

  get config(): TableConfig {return this.timeline.config;}

  /** The last commit that the snapshot includes. Undefined for a table without commits. */
  get instant(): string | undefined {
    return this.timeline.commits.filter(({ time }) => time <= this.until).at(-1)?.time;
  }

  partitions(signal?: AbortSignal): Promise<readonly string[]> {
    if (!this.allPartitions) {
      this.allPartitions = this.metadata?.partitionPaths() ?? listPartitions(this.storage, signal);
      this.allPartitions.catch(() => {this.allPartitions = undefined;});
    }
    return this.allPartitions;
  }

  /** File groups that commits replaced, and those with a pending compaction. */
  changedGroups(signal?: AbortSignal): NonNullable<Snapshot['changes']> {
    if (!this.changes) {
      this.changes = Promise.all([replacedGroups(this.timeline, signal), pendingCompactions(this.timeline, signal)])
        .then(([replaced, compactions]) => ({ replaced, compactions }));
      this.changes.catch(() => {this.changes = undefined;});
    }
    return this.changes;
  }

  /** Every data file there is, those of unfinished commits included. */
  async files(signal?: AbortSignal): Promise<(BaseFile | LogFile)[]> {
    return [...(await this.dataFiles(await this.partitions(signal), signal)).values()].flat();
  }

  /** All file groups of some partitions, with every slice that still exists. */
  async fileGroups(partitions: readonly string[], signal?: AbortSignal): Promise<readonly FileGroup[]> {
    const { timeline, groups } = this;
    const missing = partitions.filter((partition) => !groups.has(partition));
    if (missing.length > 0) {
      const load = async (list: Promise<ReadonlyMap<string, readonly (BaseFile | LogFile)[]>>, partition: string) => {
        const [files, { compactions }] = await Promise.all([list, this.changedGroups(signal)]);
        return fileGroups(timeline, files.get(partition) ?? [], compactions);
      };
      const files = this.dataFiles(missing, signal);
      for (const partition of missing) {
        const loading = load(files, partition);
        loading.catch(() => {groups.delete(partition);});
        groups.set(partition, loading);
      }
    }
    return (await Promise.all(partitions.map((partition) => groups.get(partition) as Promise<readonly FileGroup[]>))).flat();
  }

  private async dataFiles(partitions: readonly string[], signal?: AbortSignal): Promise<ReadonlyMap<string, readonly (BaseFile | LogFile)[]>> {
    if (!this.metadata) {
      return new Map(await mapParallel(partitions, 32, async (partition) => [partition, await listDataFiles(this.storage, partition, signal)] as const));
    }
    const files = new Map<string, (BaseFile | LogFile)[]>(partitions.map((partition) => [partition, []]));
    for (const file of await this.metadata.files(partitions)) {files.get(file.partition)?.push(file);}
    return files;
  }

  /** The slices that hold the table's rows, without those that cannot have a row for which the condition holds. */
  async slices({ condition, keys, baseOnly, groups: wanted, signal }: SliceQuery = {}): Promise<FileSlice[]> {
    const { until } = this;
    const candidates = wanted ? [...wanted.keys()] : await this.partitions(signal);
    const isRelevant = await this.partitionFilter(candidates, condition, baseOnly);
    const partitions = candidates.filter(isRelevant);
    const [groups, { replaced, compactions }, cleaned] = await Promise.all([
      this.fileGroups(partitions, signal), this.changedGroups(signal), this.cleanedFiles(signal),
    ]);
    const isWanted = ({ partition, fileId }: { readonly partition: string; readonly fileId: string }): boolean =>
      wanted?.get(partition)?.has(fileId) ?? !wanted;
    const slices = visibleSlices(wanted ? groups.filter(isWanted) : groups, replaced, compactions, { until, baseOnly });
    // A clean may have taken a whole partition.
    const missing = cleaned.filter((file) => isWanted(file) && isRelevant(file.partition));
    if (missing.length > 0) {
      const older = await replacedGroups(this.timeline, signal, await this.timeline.archived());
      this.checkPresent(slices, missing, new Map([...older, ...replaced]));
    }
    return condition ? this.prune(slices, condition, keys) : slices;
  }

  /** A global index can update a partition column while keeping the row in its old folder. */
  private async partitionFilter(
    partitions: readonly string[], condition: Condition | undefined, baseOnly: boolean | undefined,
  ): Promise<(partition: string) => boolean> {
    const { config, metadata, until } = this;
    const all = () => true;
    if (!condition || config.mergeRules().mode === 'custom') {return all;}
    const columns = config.partitionFields.filter((name) => condition.paths.includes(name));
    if (columns.length === 0) {return all;}
    if (config.dropsPartitionColumns) {return (partition) => condition.match(partitionRanges(config, partition)) !== 'none';}
    // Partition statistics describe the latest snapshot. Older reads can still use per-file statistics.
    if (until !== END_OF_TIME || baseOnly || !metadata?.has(MetadataPartition.partitionStats)) {return all;}
    try {
      const stats = await metadata.partitionStats(partitions, columns);
      return (partition) => condition.match((column, type) => {
        const known = stats.get(partition)?.get(column);
        return known && statsRange(known, type);
      }) !== 'none';
    } catch (error) {
      if (error instanceof HudiError && error.code === 'FILE_NOT_FOUND') {return all;}
      throw error;
    }
  }

  /** Files the snapshot may need although a later clean removed them. */
  private async cleanedFiles(signal?: AbortSignal): Promise<(BaseFile | LogFile)[]> {
    const { timeline, until } = this;
    if (until === END_OF_TIME) {return [];}
    const cleans = timeline.of('clean', 'completed').filter(({ time }) => time > until);
    if (until < timeline.start) {cleans.push(...(await timeline.archived()).filter(({ action, time }) => action === 'clean' && time > until));}
    const details = await mapParallel(cleans, 16, (instant) => instantDetails(timeline, instant, signal));
    return details.flatMap(removedFiles).filter(({ instant }) => instant <= until);
  }

  private checkPresent(
    slices: readonly FileSlice[], cleaned: readonly (BaseFile | LogFile)[], replaced: ReadonlyMap<string, string>,
  ): void {
    const present = new Map(slices.map(({ partition, fileId, instant }) => [`${partition}\n${fileId}`, instant]));
    for (const { partition, fileId, instant } of cleaned) {
      const key = `${partition}\n${fileId}`;
      const gone = replaced.get(key);
      if (gone !== undefined && gone <= this.until) {continue;}
      if ((present.get(key) ?? '') < instant) {
        throw new HudiError('SNAPSHOT_UNAVAILABLE', `A clean removed files that the table had at ${this.until}. Read it at a later instant`);
      }
    }
  }

  private async prune(slices: FileSlice[], condition: Condition, keys: readonly string[] | undefined): Promise<FileSlice[]> {
    const { metadata } = this;
    if (!metadata) {return slices;}
    try {
      const own = keys && keys.length <= 1000 && metadata.has(MetadataPartition.bloomFilters) ? await pruneByKeys(metadata, slices, keys) : slices;
      return await this.pruneByRanges(metadata, own, condition);
    } catch (error) {
      // Somebody dropped an index since.
      if (error instanceof HudiError && error.code === 'FILE_NOT_FOUND') {return slices;}
      throw error;
    }
  }

  /** What the metadata table says about columns in some files, by path and by the names that the columns have now. */
  async statistics(
    metadata: MetadataTable, files: readonly (BaseFile | LogFile)[], columns: readonly string[],
  ): Promise<ReadonlyMap<string, ReadonlyMap<string, ColumnStats>>> {
    const { versions } = this;
    if (!versions) {return metadata.columnStats(files, columns);}
    const names = new Map<string, ReadonlyMap<string, readonly string[]>>();
    for (const instant of new Set(files.map((file) => this.writtenAt(file)))) {
      names.set(instant, new Map(await Promise.all(columns.map(async (column) => [column, await versions.statisticsNames(column, instant)] as const))));
    }
    const stats = await metadata.columnStats(files, [...new Set([...names.values()].flatMap((known) => [...known.values()].flat()))]);
    return new Map(files.flatMap((file) => {
      const path = `${file.partition}/${file.name}`;
      const [own, known] = [stats.get(path), names.get(this.writtenAt(file))];
      if (!own || !known) {return [];}
      return [[path, new Map(columns.flatMap((column) => {
        const found = known.get(column)?.map((name) => own.get(name)).find((stat) => stat !== undefined);
        return found ? [[column, found] as const] : [];
      }))] as const];
    }));
  }

  /** The commit that wrote a file. Empty for log files of older tables, whose names do not tell. */
  private writtenAt(file: BaseFile | LogFile): string {
    return file.kind === 'log' && this.config.version < 8 ? '' : file.instant;
  }

  /** The ranges of what functions make of a column that has had its name and type in all of the files. */
  private async resultRanges(metadata: MetadataTable, { results }: Condition, files: readonly (BaseFile | LogFile)[]): Promise<ReadonlyMap<string, FileRanges>> {
    const { storage, config, versions } = this;
    let wanted = results;
    if (versions) {
      const written = await Promise.all([...new Set(files.map((file) => this.writtenAt(file)))].map((instant) => versions.at(instant)));
      const isSame = (column: string): boolean => {
        const known = fieldOf(versions.current, column);
        return known !== undefined && written.every((version) => {
          const then = version && fieldOf(version, column);
          return then?.id === known.id && sameType(then?.type as HudiType, known.type);
        });
      };
      wanted = new Map([...results].filter(([, { column }]) => isSame(column)));
    }
    return wanted.size > 0 ? resultRanges(storage, config, metadata, wanted, files) : new Map();
  }

  private async pruneByRanges(metadata: MetadataTable, slices: FileSlice[], condition: Condition): Promise<FileSlice[]> {
    const { config } = this;
    // A merge function can make up values.
    if (slices.length === 0 || config.mergeRules().mode === 'custom') {return slices;}
    const fromFolder = config.dropsPartitionColumns;
    const paths = metadata.has(MetadataPartition.columnStats) ? condition.paths.filter((path) => !fromFolder || !config.partitionFields.includes(path)) : [];
    const files = slices.flatMap(filesOf);
    const [stats, results] = await Promise.all([
      paths.length > 0 ? this.statistics(metadata, files, paths) : new Map<string, ReadonlyMap<string, ColumnStats>>(),
      condition.results.size > 0 ? this.resultRanges(metadata, condition, files) : new Map<string, FileRanges>(),
    ]);
    if (stats.size === 0 && results.size === 0) {return slices;}
    return slices.filter((slice) => {
      const own = filesOf(slice);
      const folder = fromFolder ? partitionRanges(config, slice.partition) : undefined;
      return condition.match(
        (column, type) => folder?.(column, type) ?? rangeOfAll(own, type, (path) => {
          const known = stats.get(path)?.get(column);
          return known && statsRange(known, type);
        }),
        (key, type) => rangeOfAll(own, type, (path) => results.get(key)?.get(path)),
      ) !== 'none';
    });
  }
}

/** Leaves out base files that have none of the record keys. Log files can add more, and have no filters. */
async function pruneByKeys(metadata: MetadataTable, slices: FileSlice[], keys: readonly string[]): Promise<FileSlice[]> {
  const filters = await metadata.bloomFilters(slices.flatMap(({ base, logs }) => base && logs.length === 0 ? [base] : []));
  return slices.filter(({ partition, base, logs }) => {
    const stored = base && logs.length === 0 ? filters.get(`${partition}/${base.name}`) : undefined;
    if (!stored) {return true;}
    const filter = parseBloomFilter(decodeUtf8(stored.bytes), stored.type);
    return keys.some((key) => filter.mightContain(key));
  });
}

function removedFiles(details: unknown): (BaseFile | LogFile)[] {
  return entriesOf(isRecord(details) ? details.partitionMetadata : undefined).flatMap(([, entry]) => {
    if (!isRecord(entry) || !Array.isArray(entry.successDeleteFiles)) {return [];}
    const partition = String(entry.partitionPath ?? '');
    return entry.successDeleteFiles.map(String).flatMap((path) => parseDataFile(partition, path.slice(path.lastIndexOf('/') + 1), 0) ?? []);
  });
}

/** The range of values in some files. Undefined if nothing is known about one of them. */
function rangeOfAll(files: readonly { readonly partition: string; readonly name: string }[], type: HudiType, rangeOf: (path: string) => ValueRange | undefined): ValueRange | undefined {
  let range: ValueRange | undefined;
  for (const { partition, name } of files) {
    const next = rangeOf(`${partition}/${name}`);
    if (!next) {return undefined;}
    range = range ? joinRanges(range, next, comparator(type)) : next;
  }
  return range;
}

/** Reads a folder's text where only one value of the type can have led to it. */
function exactValue(text: string, type: HudiType): unknown {
  switch (kindOf(type)) {
    case 'string': case 'enum': return text;
    case 'int': return /^-?\d{1,10}$/u.test(text) ? Number(text) : undefined;
    case 'long': return /^-?\d{1,19}$/u.test(text) ? BigInt(text) : undefined;
    case 'boolean': return text === 'true' || (text === 'false' ? false : undefined);
    case 'date': return /^\d{4}-\d{2}-\d{2}$/u.test(text) ? parseDate(text) : undefined;
    default: return undefined;
  }
}

/** @internal What a partition's folder says about its partition columns. */
export function partitionRanges({ keyGenerator, partitionSpec, hiveStyle, urlEncoded }: TableConfig, partition: string): RangeOf {
  // Other key generators format the values, and users can bring their own.
  if (keyGenerator !== 'simple' && keyGenerator !== 'complex' && keyGenerator !== 'custom') {return () => undefined;}
  const names = partitionSpec.map(({ name }) => name);
  const raw = partition.split('/');
  const prefixed = names.length === 1 ? partition.startsWith(`${names[0]}=`) : names.every((name, index) => raw[index]?.startsWith(`${name}=`));
  if (prefixed !== hiveStyle || !urlEncoded && partition.includes('%')) {return () => undefined;}
  const texts = partitionTexts(partition, names);
  return (column, type) => {
    const index = names.indexOf(column);
    const text = texts?.[index];
    // Hudi called the folder of null `default` before 0.12.
    if (text === undefined || text === 'default') {return undefined;}
    // Version 6 tables do not say which columns of a custom key generator are times, whose folders have another text.
    if (keyGenerator === 'custom' && partitionSpec[index]?.type !== 'SIMPLE') {return undefined;}
    // Null and an empty text share a folder.
    if (text === null || text === NULL_PARTITION) {
      return kindOf(type) === 'string' ? { min: '', max: '', nulls: true, values: true } : { nulls: true, values: false };
    }
    const value = exactValue(text, type);
    return value === undefined ? undefined : { min: value, max: value, nulls: false, values: true };
  };
}
