import { compareUtf8 } from './bytes.js';
import { instantDetails, requestedDetails } from './commit-metadata.js';
import { corrupt } from './errors.js';
import { parseDataFile } from './file-names.js';
import type { BaseFile, LogFile } from './file-names.js';
import { fileGroups, listDataFiles, pendingCompactions, visibleSlices } from './file-view.js';
import type { FileSlice } from './file-view.js';
import { shardOf } from './hash.js';
import { HFILE_SCHEMA_KEY, openHFile, readHFileBytes } from './hfile.js';
import type { HFileReader } from './hfile.js';
import type { StoredInstant } from './instant.js';
import { decodeDeletes, Header } from './log-format.js';
import { scanLogs } from './log-scan.js';
import {
  ALL_PARTITIONS_KEY, bloomFilterKey, columnStatsKey, encodeMetadata, metadataDecoder, metadataSchemaText, partitionName, partitionStatsKey,
  secondaryPrefix, splitSecondaryKey,
} from './metadata-record.js';
import type { ColumnStats, FileInfo, MetadataRecord, RecordLocation, StatValue, StoredBloomFilter } from './metadata-record.js';
import { comparator } from './ordering.js';
import { mapParallel } from './parallel.js';
import { escapeGroupName } from './partition-path.js';
import { storageSource } from './parquet-read.js';
import { subStorage } from './sub-storage.js';
import { readTableConfig } from './table-config.js';
import { decodeUtf8, entriesOf, isRecord } from './text.js';
import { FIRST_INSTANTS, loadTimeline } from './timeline.js';
import type { Timeline } from './timeline.js';
import { decodeUnscaled } from './values.js';

/** @internal */
export const METADATA_FOLDER = '.hoodie/metadata';
/** Commits that build a metadata table start with it. */
const endOfTime = '99999999999999999';

/** @internal Partitions of a metadata table. Those of secondary and expression indexes have the index name behind a prefix. */
export const MetadataPartition = {
  files: 'files', columnStats: 'column_stats', partitionStats: 'partition_stats', bloomFilters: 'bloom_filters',
  recordIndex: 'record_index', secondaryIndex: 'secondary_index_', expressionIndex: 'expr_index_',
} as const;

function compareSigned(left: Uint8Array, right: Uint8Array): number {
  const length = Math.min(left.length, right.length);
  for (let index = 0; index < length; index++) {
    const order = ((left[index] as number) << 24) - ((right[index] as number) << 24);
    if (order !== 0) {return order;}
  }
  return left.length - right.length;
}

/** Java's position of decimals in `ValueType`. */
const decimalOrdinal = 10;

const numbers = comparator('double');

/** Orders two wrapped values the way Java orders what they stand for. Undefined where their types differ. */
function compareStats(left: StatValue, right: StatValue, stats: ColumnStats): number | undefined {
  if (left.type !== right.type) {return undefined;}
  const [a, b] = [left.value, right.value];
  if (a instanceof Uint8Array && b instanceof Uint8Array) {
    if (left.type !== 'decimal' && stats.valueType?.ordinal !== decimalOrdinal) {return compareSigned(a, b);}
    const [x, y] = [decodeUnscaled(a), decodeUnscaled(b)];
    return x < y ? -1 : x > y ? 1 : 0;
  }
  if (typeof a === 'object' || typeof b === 'object') {return undefined;}
  if (typeof a === 'number') {return numbers(a, b);}
  return (a as bigint) < (b as bigint) ? -1 : (a as bigint) > (b as bigint) ? 1 : 0;
}

function pick(left: StatValue | null, right: StatValue | null, stats: ColumnStats, sign: 1 | -1): StatValue | null {
  if (!left) {return right;}
  if (!right) {return left;}
  const order = compareStats(left, right, stats);
  // Both bounds go when they cannot be compared, and readers take that as unknown.
  return order === undefined ? null : order * sign <= 0 ? left : right;
}

function combineStats(older: ColumnStats, newer: ColumnStats): ColumnStats {
  if (newer.deleted || older.deleted || newer.tight) {return newer;}
  const isKnown = [older, newer].every(({ min, max, values, nulls }) => min || max || values <= nulls);
  return {
    ...newer,
    min: isKnown ? pick(older.min, newer.min, newer, 1) : null, max: isKnown ? pick(older.max, newer.max, newer, -1) : null,
    values: older.values + newer.values, nulls: older.nulls + newer.nulls,
    size: older.size + newer.size, plainSize: older.plainSize + newer.plainSize,
  };
}

function combineFiles(older: ReadonlyMap<string, FileInfo>, newer: ReadonlyMap<string, FileInfo>): ReadonlyMap<string, FileInfo> {
  const files = new Map(older);
  for (const [name, info] of newer) {
    const known = files.get(name);
    if (!known) {files.set(name, info);} else if (info.deleted) {files.delete(name);} else {
      files.set(name, { size: known.deleted ? info.size : Math.max(known.size, info.size), deleted: false });
    }
  }
  return files;
}

/** Which file group has which of the keys. */
function byGroup(groups: readonly FileSlice[], keys: Iterable<string>, shardKey: (key: string) => string = (key) => key): (readonly [FileSlice | undefined, Wanted])[] {
  if (groups.length === 0) {return [];}
  const shards = new Map<number, string[]>();
  for (const key of keys) {
    const shard = shardOf(shardKey(key), groups.length);
    const list = shards.get(shard);
    if (list) {list.push(key);} else {shards.set(shard, [key]);}
  }
  return Array.from(shards, ([shard, list]) => [groups[shard], { keys: sorted(list) }]);
}

/** A row without what it says about things that are gone, which only matters as long as older rows are there. */
function withoutDeleted(row: MetadataRecord): MetadataRecord | undefined {
  if (row.files) {return { ...row, files: new Map([...row.files].filter(([, { deleted }]) => !deleted)) };}
  return row.stats?.deleted || row.bloomFilter?.deleted || row.secondary?.deleted ? undefined : row;
}

const groupPrefixes: Readonly<Record<string, string>> = {
  [MetadataPartition.files]: 'files-', [MetadataPartition.columnStats]: 'col-stats-', [MetadataPartition.partitionStats]: 'partition-stats-',
  [MetadataPartition.bloomFilters]: 'bloom-filters-', [MetadataPartition.recordIndex]: 'record-index-',
};

/** @internal How the file groups of a metadata partition are called, up to their number. */
export function indexGroupPrefix(partition: string, dataPartition?: string): string {
  const prefix = groupPrefixes[partition] ?? `${partition.replaceAll('_', '-')}-`;
  return dataPartition === undefined ? prefix : `${prefix}${escapeGroupName(dataPartition)}-`;
}

/** @internal Applies a newer row of a metadata table to an older one. */
export function combineMetadata(older: MetadataRecord | undefined, newer: MetadataRecord): MetadataRecord {
  if (!older) {return newer;}
  if (older.files && newer.files) {return { ...newer, files: combineFiles(older.files, newer.files) };}
  if (older.stats && newer.stats) {return { ...newer, stats: combineStats(older.stats, newer.stats) };}
  return newer;
}

/** Undefined stands for a row that was deleted. */
type Rows = Map<string, MetadataRecord | undefined>;

/** Which rows of a file group a reader wants: all, those with a key, or those whose key has a prefix. */
interface Wanted {
  readonly keys?: readonly string[];
  readonly prefixes?: readonly string[];
}

interface LogRows {
  readonly file?: HFileReader;
  readonly decode?: (value: Uint8Array) => MetadataRecord;
  readonly deleted?: ReadonlySet<string>;
}

async function readRows(file: HFileReader, decode: (value: Uint8Array) => MetadataRecord, { keys, prefixes }: Wanted): Promise<[string, MetadataRecord][]> {
  if (keys) {return [...await file.lookup(keys)].map(([key, value]) => [key, decode(value)]);}
  const rows: [string, MetadataRecord][] = [];
  if (prefixes) {
    for await (const { key, value } of file.lookupPrefixes(prefixes)) {rows.push([key, decode(value)]);}
    return rows;
  }
  for await (const batch of file.entryBatches()) {for (const { key, value } of batch) {rows.push([key, decode(value)]);}}
  return rows;
}

function sorted(keys: Iterable<string>): string[] {
  return [...new Set(keys)].sort(compareUtf8);
}

/** @internal The instants that a rollback or restore undid. */
export async function undoneInstants(timeline: Timeline, instant: StoredInstant, signal?: AbortSignal): Promise<string[]> {
  const details = await instantDetails(timeline, instant, signal);
  if (!isRecord(details)) {
    const plan = await requestedDetails(timeline, instant, signal);
    const target = isRecord(plan) && isRecord(plan.instantToRollback) ? plan.instantToRollback.commitTime : undefined;
    return typeof target === 'string' ? [target] : [];
  }
  const rollbacks = instant.action === 'rollback' ? [details] : entriesOf(details.hoodieRestoreMetadata).flatMap(([, own]) => own);
  return rollbacks.flatMap((rollback) => isRecord(rollback) && Array.isArray(rollback.commitsRollback) ? rollback.commitsRollback.map(String) : []);
}

/**
 * @internal The table inside a table that lists its files and holds its indexes. Its rows are as new as the table's
 * timeline it was opened with.
 */
export class MetadataTable {
  private readonly slices = new Map<string, Promise<readonly FileSlice[]>>();
  private readonly bases = new Map<string, Promise<HFileReader>>();
  private readonly logs = new Map<FileSlice, Promise<readonly LogRows[]>>();
  private allPartitions: Promise<readonly string[]> | undefined;

  private constructor(
    readonly timeline: Timeline, readonly partitions: readonly string[], private readonly within: (instant: string) => boolean,
    private readonly signal?: AbortSignal,
  ) {}

  /** Undefined for a table without one. Writers also need the partitions that someone is `building`. */
  static async open(data: Timeline, signal?: AbortSignal, building = false): Promise<MetadataTable | undefined> {
    const partitions = data.config.metadataPartitions;
    // Up to version 5 its logs have deletes in a format of Java's own. Such tables are only read, which works from the files as well.
    if (!partitions.includes(MetadataPartition.files) || data.config.version < 6) {return undefined;}
    const storage = subStorage(data.storage, METADATA_FOLDER);
    const config = await readTableConfig(storage, signal);
    if (!config) {return undefined;}
    const timeline = await loadTimeline(storage, config, signal);
    const table = new MetadataTable(timeline, partitions, await validInstants(data, timeline, signal), signal);
    if (!building) {return table;}
    const added = data.config.writtenMetadataPartitions.filter((name) => !partitions.includes(name));
    // Before it has file groups, whoever builds a partition will find this commit by itself.
    const started = (await mapParallel(added, 8, async (name) => (await table.groups(name)).length > 0 ? [name] : [])).flat();
    return started.length === 0 ? table : new MetadataTable(timeline, [...partitions, ...started], table.within, signal);
  }

  has(partition: string): boolean {
    return this.partitions.includes(partition);
  }

  /** Whether readers of the table take the rows of a commit into account. */
  counts(instant: string): boolean {return this.within(instant);}

  /** The file groups of a partition, in the order in which keys are spread over them. */
  groups(partition: string): Promise<readonly FileSlice[]> {
    let slices = this.slices.get(partition);
    if (!slices) {
      slices = this.loadGroups(partition);
      slices.catch(() => {this.slices.delete(partition);});
      this.slices.set(partition, slices);
    }
    return slices;
  }

  private async loadGroups(partition: string): Promise<readonly FileSlice[]> {
    const { timeline, signal } = this;
    const [files, compactions] = await Promise.all([
      listDataFiles(timeline.storage, partition, signal), pendingCompactions(timeline, signal),
    ]);
    const slices = visibleSlices(await fileGroups(timeline, files, compactions), new Map(), compactions, { until: endOfTime });
    return slices.sort((left, right) => left.fileId < right.fileId ? -1 : 1);
  }

  private base(slice: FileSlice): Promise<HFileReader> | undefined {
    const { base } = slice;
    if (!base) {return undefined;}
    let file = this.bases.get(base.path);
    if (!file) {
      file = openHFile(storageSource(this.timeline.storage, base.path, base.size, this.signal));
      file.catch(() => {this.bases.delete(base.path);});
      this.bases.set(base.path, file);
    }
    return file;
  }

  private logRows(slice: FileSlice): Promise<readonly LogRows[]> {
    let rows = this.logs.get(slice);
    if (!rows) {
      rows = this.loadLogs(slice);
      rows.catch(() => {this.logs.delete(slice);});
      this.logs.set(slice, rows);
    }
    return rows;
  }

  private async loadLogs(slice: FileSlice): Promise<readonly LogRows[]> {
    const { timeline, within, signal } = this;
    const blocks = await scanLogs(timeline.storage, slice.logs, { timeline, until: endOfTime, within, signal });
    return mapParallel(blocks, 8, async ({ block }): Promise<LogRows> => {
      const content = await block.content();
      if (block.kind === 'delete') {return { deleted: new Set(decodeDeletes(content).map(({ key }) => key)) };}
      if (block.kind !== 'hfile') {throw corrupt(`A metadata table has a log block of the kind ${block.kind}`);}
      return { file: await readHFileBytes(content), decode: metadataDecoder(block.header.get(Header.schema) ?? metadataSchemaText) };
    });
  }

  /** Reads one file group: its base file, then the changes in the order in which they were made. */
  private async readGroup(slice: FileSlice, wanted: Wanted): Promise<Rows> {
    const rows: Rows = new Map();
    const [base, logs] = await Promise.all([this.base(slice), this.logRows(slice)]);
    if (base) {
      const schema = base.fileInfo.get(HFILE_SCHEMA_KEY);
      const decode = metadataDecoder(schema ? decodeUtf8(schema) : metadataSchemaText);
      for (const [key, row] of await readRows(base, decode, wanted)) {rows.set(key, row);}
    }
    for (const { file, decode, deleted } of logs) {
      if (deleted) {
        for (const key of rows.keys()) {if (deleted.has(key)) {rows.set(key, undefined);}}
      } else if (file && decode) {
        for (const [key, row] of await readRows(file, decode, wanted)) {rows.set(key, combineMetadata(rows.get(key), row));}
      }
    }
    return rows;
  }

  /** What a new base file for a file group holds, sorted by key. */
  async contents(slice: FileSlice): Promise<{ readonly key: string; readonly value: Uint8Array }[]> {
    const [base, logs] = await Promise.all([this.base(slice), this.logRows(slice)]);
    const schema = base?.fileInfo.get(HFILE_SCHEMA_KEY);
    const text = schema ? decodeUtf8(schema) : metadataSchemaText;
    const decode = metadataDecoder(text);
    const updates: [string, MetadataRecord | undefined][] = [];
    const changed = new Set<string>();
    for (const { file, decode: read, deleted } of logs) {
      for (const key of deleted ?? []) {updates.push([key, undefined]); changed.add(key);}
      if (file && read) {for (const row of await readRows(file, read, {})) {updates.push(row); changed.add(row[0]);}}
    }
    const entries: { key: string; value: Uint8Array }[] = [];
    const rows: Rows = new Map();
    if (base) {
      for await (const batch of base.entryBatches()) {
        for (const { key, value } of batch) {
          if (changed.has(key)) {rows.set(key, decode(value));} else {entries.push({ key, value: text === metadataSchemaText ? value.slice() : encodeMetadata(decode(value)) });}
        }
      }
    }
    for (const [key, row] of updates) {rows.set(key, row && combineMetadata(rows.get(key), row));}
    for (const [key, row] of rows) {
      const kept = row && withoutDeleted(row);
      if (kept) {entries.push({ key, value: encodeMetadata(kept) });}
    }
    return entries.sort((left, right) => compareUtf8(left.key, right.key));
  }

  /** Finds rows by their keys. Rows that do not exist are not in the result. */
  async lookup(
    partition: string, keys: Iterable<string>, shardKey: (key: string) => string = (key) => key, among?: readonly FileSlice[],
  ): Promise<Map<string, MetadataRecord>> {
    return this.collect(byGroup(among ?? await this.groups(partition), keys, shardKey));
  }

  /** What the base file and each log file say about some keys, oldest first. */
  private async layers(partition: string, keys: Iterable<string>): Promise<Map<string, MetadataRecord[]>> {
    const found = new Map<string, MetadataRecord[]>();
    await mapParallel(byGroup(await this.groups(partition), keys), 16, async ([slice, wanted]) => {
      if (!slice) {return;}
      const [base, logs] = await Promise.all([this.base(slice), this.logRows(slice)]);
      const schema = base?.fileInfo.get(HFILE_SCHEMA_KEY);
      const files = [{ file: base, decode: metadataDecoder(schema ? decodeUtf8(schema) : metadataSchemaText) }, ...logs];
      for (const { file, decode } of files) {
        if (!file || !decode) {continue;}
        for (const [key, row] of await readRows(file, decode, wanted)) {
          const known = found.get(key);
          if (known) {known.push(row);} else {found.set(key, [row]);}
        }
      }
    });
    return found;
  }

  /** Every row of a partition. */
  async scan(partition: string): Promise<Map<string, MetadataRecord>> {
    return this.collect((await this.groups(partition)).map((group) => [group, {}]));
  }

  private async collect(reads: readonly (readonly [FileSlice | undefined, Wanted])[]): Promise<Map<string, MetadataRecord>> {
    const found = new Map<string, MetadataRecord>();
    const parts = await mapParallel(reads, 16, ([group, wanted]) => group ? this.readGroup(group, wanted) : Promise.resolve<Rows>(new Map()));
    for (const part of parts) {for (const [key, row] of part) {if (row) {found.set(key, row);}}}
    return found;
  }

  /** The paths of all partitions of the table. */
  partitionPaths(): Promise<readonly string[]> {
    if (!this.allPartitions) {
      this.allPartitions = this.lookup(MetadataPartition.files, [ALL_PARTITIONS_KEY]).then((rows) => {
        const { files } = rows.get(ALL_PARTITIONS_KEY) ?? {};
        return [...files ?? []].flatMap(([name, { deleted }]) => deleted ? [] : [name === '.' ? '' : name]).sort();
      });
      this.allPartitions.catch(() => {this.allPartitions = undefined;});
    }
    return this.allPartitions;
  }

  /** The data files of some partitions. */
  async files(partitions: readonly string[]): Promise<(BaseFile | LogFile)[]> {
    const rows = await this.lookup(MetadataPartition.files, partitions.map(partitionName));
    const files: (BaseFile | LogFile)[] = [];
    for (const partition of partitions) {
      for (const [name, { size, deleted }] of rows.get(partitionName(partition))?.files ?? []) {
        const file = deleted ? undefined : parseDataFile(partition, name, size);
        if (file) {files.push(file);}
      }
    }
    return files;
  }

  /** Statistics of columns, by file path and column. Files without statistics are not in the result. */
  async columnStats(
    files: readonly { readonly partition: string; readonly name: string }[], columns: readonly string[], index: string = MetadataPartition.columnStats,
  ): Promise<ReadonlyMap<string, ReadonlyMap<string, ColumnStats>>> {
    const wanted = new Map<string, readonly [string, string]>();
    for (const { partition, name } of files) {
      for (const column of columns) {wanted.set(columnStatsKey(partition, name, column), [`${partition}/${name}`, column]);}
    }
    const found = new Map<string, Map<string, ColumnStats>>();
    for (const [key, { stats }] of await this.lookup(index, wanted.keys())) {
      const [file, column] = wanted.get(key) as readonly [string, string];
      if (!stats || stats.deleted) {continue;}
      const known = found.get(file);
      if (known) {known.set(column, stats);} else {found.set(file, new Map([[column, stats]]));}
    }
    return found;
  }

  /** Statistics of columns over whole partitions, by partition and column. */
  async partitionStats(partitions: readonly string[], columns: readonly string[]): Promise<ReadonlyMap<string, ReadonlyMap<string, ColumnStats>>> {
    const wanted = new Map<string, readonly [string, string]>();
    for (const partition of partitions) {for (const column of columns) {wanted.set(partitionStatsKey(partition, column), [partition, column]);}}
    const found = new Map<string, Map<string, ColumnStats>>();
    for (const [key, { stats }] of await this.lookup(MetadataPartition.partitionStats, wanted.keys())) {
      const [partition, column] = wanted.get(key) as readonly [string, string];
      if (!stats || stats.deleted) {continue;}
      const known = found.get(partition);
      if (known) {known.set(column, stats);} else {found.set(partition, new Map([[column, stats]]));}
    }
    return found;
  }

  /**
   * Every record there is of partitions' statistics, by key. Hudi puts those of log files together before it takes the base file,
   * so one that was replaced long ago can still meet the newest one.
   */
  async partitionStatsLayers(partitions: readonly string[], columns: readonly string[]): Promise<ReadonlyMap<string, readonly ColumnStats[]>> {
    const keys = partitions.flatMap((partition) => columns.map((column) => partitionStatsKey(partition, column)));
    const layers = await this.layers(MetadataPartition.partitionStats, keys);
    return new Map(Array.from(layers, ([key, rows]) => [key, rows.flatMap(({ stats }) => stats && !stats.deleted ? [stats] : [])]));
  }

  /** Bloom filters of base files, by file path. */
  async bloomFilters(
    files: readonly { readonly partition: string; readonly name: string }[], index: string = MetadataPartition.bloomFilters,
  ): Promise<ReadonlyMap<string, StoredBloomFilter>> {
    const wanted = new Map(files.map(({ partition, name }) => [bloomFilterKey(partition, name), `${partition}/${name}`]));
    const found = new Map<string, StoredBloomFilter>();
    for (const [key, { bloomFilter }] of await this.lookup(index, wanted.keys())) {
      if (bloomFilter && !bloomFilter.deleted) {found.set(wanted.get(key) as string, bloomFilter);}
    }
    return found;
  }

  /** Whether each partition of the table has record index file groups of its own. */
  async indexesRecordsByPartition(): Promise<boolean> {
    const [first] = await this.groups(MetadataPartition.recordIndex);
    return first !== undefined && first.fileId.split('-').length === 5;
  }

  /** Finds rows by record key. Keys that no row has are not in the result. */
  async recordLocations(keys: Iterable<string>, dataPartition?: string): Promise<ReadonlyMap<string, RecordLocation>> {
    const found = new Map<string, RecordLocation>();
    const groups = dataPartition === undefined ? undefined : await this.partitionGroups(MetadataPartition.recordIndex, dataPartition);
    for (const [key, { location }] of await this.lookup(MetadataPartition.recordIndex, keys, undefined, groups)) {if (location) {found.set(key, location);}}
    return found;
  }

  /** The file groups that a record index has for one partition of the table. */
  async partitionGroups(partition: string, dataPartition: string): Promise<readonly FileSlice[]> {
    const prefix = indexGroupPrefix(partition, dataPartition);
    return (await this.groups(partition)).filter(({ fileId }) => fileId.startsWith(prefix) && /^\d{4}-0$/u.test(fileId.slice(prefix.length)));
  }

  /** The keys of the rows that have one of the values in a column with a secondary index. */
  async secondaryLookup(index: string, values: readonly (string | null)[], spreadByValue: boolean): Promise<Set<string>> {
    const groups = await this.groups(index);
    const reads = new Map<number, string[]>();
    for (const prefix of sorted(values.map(secondaryPrefix))) {
      for (const shard of spreadByValue ? [shardOf(prefix, groups.length)] : groups.keys()) {
        const list = reads.get(shard);
        if (list) {list.push(prefix);} else {reads.set(shard, [prefix]);}
      }
    }
    const rows = await this.collect([...reads].map(([shard, prefixes]) => [groups[shard], { prefixes }]));
    const keys = new Set<string>();
    for (const [key, { secondary }] of rows) {if (!secondary?.deleted) {keys.add(splitSecondaryKey(key).recordKey);}}
    return keys;
  }
}

/** Writers finish a metadata commit before the commit it describes, so some of its log blocks may not count yet. */
async function validInstants(data: Timeline, metadata: Timeline, signal?: AbortSignal): Promise<(instant: string) => boolean> {
  const pending = new Set<string>();
  const valid = new Set<string>();
  for (const { time, state } of data.instants) {(state === 'completed' ? valid : pending).add(time);}
  let compacted = '';
  for (const { time, action, state } of metadata.instants) {
    if (state !== 'completed') {continue;}
    if (action === 'deltacommit' ? time.startsWith(FIRST_INSTANTS) || !pending.has(time) : action === 'rollback' || action === 'restore') {valid.add(time);}
    if (action === 'commit' && time > compacted) {compacted = time;}
  }
  const undone = data.instants.filter(({ time, action, state }) =>
    state === 'completed' && time > compacted && (action === 'rollback' || action === 'restore'));
  for (const instants of await mapParallel(undone, 8, (instant) => undoneInstants(data, instant, signal))) {
    for (const time of instants) {valid.add(time);}
  }
  const first = metadata.instants[0]?.time ?? '';
  return (instant) => valid.has(instant) || instant < first && !pending.has(instant);
}
