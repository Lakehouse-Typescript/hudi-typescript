import { mightHold, openBaseFile } from './base-file.js';
import { BucketIndex } from './bucket-index.js';
import { statsRange } from './column-range.js';
import { commitMetadata } from './commit-metadata.js';
import { HudiCommitConflictError, invalid, UnsupportedHudiFeatureError } from './errors.js';
import { filesOf } from './file-view.js';
import type { FileSlice } from './file-view.js';
import { splitsRecordIndex } from './index-definitions.js';
import type { IndexDefinitions } from './index-definitions.js';
import { recordKeys } from './key-generator.js';
import { KeyLookup } from './key-lookup.js';
import { decodeDeletes } from './log-format.js';
import { scanLogs } from './log-scan.js';
import { MetadataPartition } from './metadata-table.js';
import { mapParallel } from './parallel.js';
import type { ColumnVector } from './parquet-read.js';
import { fieldOf, RECORD_KEY_FIELD } from './schema.js';
import type { HudiField } from './schema.js';
import type { ReaderOptions, RowMerge, SliceSource } from './scan.js';
import { sliceReader } from './scan.js';
import type { Settings } from './settings.js';
import type { PlacedBatch } from './slice-reader.js';
import type { FileIds, SliceQuery, Snapshot } from './snapshot.js';
import type { TableConfig } from './table-config.js';

/** @internal How a writer finds the rows that are there already. */
export interface IndexChoice {
  readonly kind: 'files' | 'records' | 'buckets';
  /** A key is unique in the whole table, or only within a partition. */
  readonly scope: 'table' | 'partition';
  /** A row whose partition changed goes to the new one. Otherwise it stays where it was. */
  readonly moves: boolean;
}

/** @internal */
export async function chooseIndex(settings: Settings, { metadata }: Snapshot, definitions: IndexDefinitions): Promise<IndexChoice> {
  const { config } = settings;
  const hasRecords = metadata?.has(MetadataPartition.recordIndex) === true;
  const isSplit = hasRecords && await splitsRecordIndex(definitions, metadata);
  const type = (settings.get('hoodie.index.type') ?? (hasRecords ? isSplit ? 'RECORD_LEVEL_INDEX' : 'RECORD_INDEX' : 'SIMPLE')).toUpperCase();
  const choice = (kind: IndexChoice['kind'], scope: IndexChoice['scope'], key?: string): IndexChoice => ({
    kind, scope, moves: key === undefined || settings.flag(key, true),
  });
  switch (type) {
    case 'SIMPLE': case 'BLOOM': case 'INMEMORY': return choice('files', 'partition');
    case 'GLOBAL_SIMPLE': return choice('files', 'table', 'hoodie.simple.index.update.partition.path');
    case 'GLOBAL_BLOOM': return choice('files', 'table', 'hoodie.bloom.index.update.partition.path');
    case 'BUCKET':
      if (!config.metaFields && config.recordKeyFields.length === 0) {throw invalid('A bucket index needs a record key');}
      return choice('buckets', 'partition');
    case 'RECORD_INDEX': case 'GLOBAL_RECORD_LEVEL_INDEX':
      return choice(hasRecords && !isSplit ? 'records' : 'files', 'table', 'hoodie.record.index.update.partition.path');
    case 'RECORD_LEVEL_INDEX': return choice(hasRecords ? 'records' : 'files', 'partition');
    default: throw new UnsupportedHudiFeatureError(`hoodie.index.type=${type} is an index that Hudi keeps outside of the table`);
  }
}

/** @internal Rows that are looked for. */
export interface Wanted {
  readonly keys: readonly string[];
  /** The partition of each row. Undefined when a row can be in any. */
  readonly partitions: readonly string[] | undefined;
  readonly rows: readonly number[];
}

/** @internal Where rows are: for each file slice, those of its rows that were looked for. A row can be in more than one. */
export type Located = ReadonlyMap<FileSlice, readonly number[]>;

type KeyMap = Map<string, number | number[]>;

/** Gives the key column of rows that were read with {@link keyFields}. */
function keyColumn(config: TableConfig, fields: readonly HudiField[]): (columns: readonly ColumnVector[], rows: number) => ColumnVector {
  if (config.metaFields) {return ([keys]) => keys as ColumnVector;}
  const key = recordKeys(config, fields);
  if (!key) {throw invalid('The table has no record key');}
  return (columns, rows) => Array.from({ length: rows }, (_, row) => key(columns, row));
}

function keyFields({ config, stored }: SliceSource): HudiField[] {
  const names = config.metaFields ? [RECORD_KEY_FIELD] : config.recordKeyFields.map((name) => name.split('.')[0] as string);
  return [...new Set(names)].flatMap((name) => fieldOf(stored, name) ?? []);
}

/** @internal Reads the keys of a slice's rows, a part at a time. Parts without one of the keys in `among` can be left out. */
export async function* sliceKeys(source: SliceSource, slice: FileSlice, merge: RowMerge | undefined, signal?: AbortSignal, among?: KeyLookup<unknown>): AsyncGenerator<ColumnVector, void, undefined> {
  for await (const { keys } of keyedRows(source, slice, [], merge, signal, { among })) {yield keys;}
}

/** @internal Reads some columns of a slice's rows with their keys, a part at a time. A condition can only be about the key columns. */
export async function* keyedRows(
  source: SliceSource, slice: FileSlice, wanted: readonly HudiField[], merge: RowMerge | undefined, signal?: AbortSignal,
  only?: Pick<ReaderOptions, 'condition' | 'keys' | 'among'>,
): AsyncGenerator<{ readonly keys: ColumnVector; readonly columns: readonly ColumnVector[] } & Pick<PlacedBatch, 'placeOf'>, void, undefined> {
  const own = keyFields(source);
  const fields = [...own, ...wanted.filter(({ name }) => !own.some((field) => field.name === name))];
  const keys = keyColumn(source.config, own);
  const slots = wanted.map(({ name }) => fields.findIndex((field) => field.name === name));
  for await (const { rows, columns, placeOf } of sliceReader(source, fields, { ...only, merge, signal }).read(slice)) {
    yield { keys: keys(columns, rows), columns: slots.map((slot) => columns[slot] as ColumnVector), placeOf };
  }
}

/** @internal Whether a commit that wrote to the slice's log says that it inserted or deleted rows there, or whether that is unknown. */
export async function logsHave({ timeline }: Snapshot, { partition, fileId, logs }: FileSlice, count: 'numInserts' | 'numDeletes', signal?: AbortSignal): Promise<boolean> {
  for (const instant of new Set(logs.filter(({ cdc }) => !cdc).map((log) => log.instant))) {
    const commit = timeline.commits.find(({ time }) => time === instant);
    const own = commit && (await commitMetadata(timeline, commit, signal)).stats.get(partition)?.filter((stat) => stat.fileId === fileId);
    if (!own || own.length === 0 || own.some((stat) => stat[count] > 0)) {return true;}
  }
  return false;
}

/** @internal The keys of all delete blocks in a slice's log. */
export async function keysDeletedInLogs({ storage, timeline, until }: Snapshot, { logs }: FileSlice, signal?: AbortSignal): Promise<Set<string>> {
  const keys = new Set<string>();
  for (const { block } of await scanLogs(storage, logs, { timeline, until, signal })) {
    if (block.kind === 'delete') {for (const { key } of decodeDeletes(await block.content())) {keys.add(key);}}
  }
  return keys;
}

/** @internal Stands for the place of a key that several rows of a base file have. */
export const severalPlaces = -1;

/** @internal Finds rows by their keys. */
export class RowFinder {
  /** Where the base files of a table that merges on read have the keys that were looked for, unless an index knew the file group. */
  readonly places = new Map<FileSlice, ReadonlyMap<string, number>>();

  constructor(
    private readonly snapshot: Snapshot, private readonly settings: Settings, private readonly definitions: IndexDefinitions,
    private readonly merge: RowMerge | undefined, private readonly signal: AbortSignal | undefined,
  ) {}

  /** Writers with a bucket index do not know which rows are new. */
  private get isBucketed(): boolean {return this.settings.get('hoodie.index.type')?.toUpperCase() === 'BUCKET';}

  /**
   * `among` limits the search to some file groups. A key whose row was deleted in a log file is found where it was, unless `onlyLive`
   * is set.
   */
  async find(wanted: Wanted, kind: IndexChoice['kind'], { among, onlyLive = false }: { readonly among?: FileIds; readonly onlyLive?: boolean } = {}): Promise<Located> {
    if (wanted.rows.length === 0) {return new Map();}
    if (kind === 'buckets') {return this.findBuckets(wanted, among);}
    if (kind === 'records') {return this.findRecords(wanted, among);}
    return this.findInFiles(wanted, among, onlyLive);
  }

  /** Without partitions, a row is taken to be in the bucket of each partition. */
  private async findBuckets({ keys, rows, partitions }: Wanted, among?: FileIds): Promise<Located> {
    const index = new BucketIndex(this.settings);
    const byBucket = new Map<string, FileSlice>();
    let split = false;
    const folders = new Set<string>();
    for (const slice of await this.slicesOf(rows, partitions, among)) {
      const bucket = BucketIndex.bucketOfGroup(slice.fileId);
      if (bucket === undefined || bucket >= index.buckets) {
        throw invalid(`The file group ${slice.fileId} is not one of ${index.buckets} buckets. Set hoodie.bucket.index.num.buckets to what the table was written with`);
      }
      const slot = `${slice.partition}\n${bucket}`;
      split ||= byBucket.has(slot);
      byBucket.set(slot, slice);
      folders.add(slice.partition);
    }
    const located = new Map<FileSlice, number[]>();
    let remaining: Iterable<number> = rows;
    if (split) {
      // Older partition moves could leave several groups for one bucket. Route existing
      // keys to their actual groups and use a single group per bucket for new keys.
      const found = await this.findInFiles({ keys, partitions, rows }, among, false);
      if (!partitions) {return found;}
      const missing = new Set(rows);
      for (const [slice, own] of found) {
        located.set(slice, [...own]);
        byBucket.set(`${slice.partition}\n${BucketIndex.bucketOfGroup(slice.fileId)}`, slice);
        for (const row of own) {missing.delete(row);}
      }
      remaining = missing;
    }
    for (const row of remaining) {
      const bucket = index.bucketOf(keys[row] as string);
      for (const partition of partitions ? [partitions[row] as string] : folders) {
        const slice = byBucket.get(`${partition}\n${bucket}`);
        if (slice) {put(located, slice, row);}
      }
    }
    return located;
  }

  /** The slices that rows can be in, by their partitions. */
  async slicesOf(
    rows: readonly number[], partitions: readonly string[] | undefined, among?: FileIds, query: Pick<SliceQuery, 'condition' | 'keys'> = {},
  ): Promise<FileSlice[]> {
    const { snapshot, signal } = this;
    let folders: Iterable<string> | undefined;
    if (partitions) {
      const wanted = new Set<string>();
      for (const row of rows) {wanted.add(partitions[row] as string);}
      folders = wanted;
    }
    if (!folders) {return snapshot.slices({ ...query, ...(among && { groups: among }), signal });}
    const known = new Set(await snapshot.partitions(signal));
    const groups = new Map<string, ReadonlySet<string>>();
    const present = [...folders].filter((partition) => known.has(partition));
    for (const { partition, fileId } of await snapshot.fileGroups(present, signal)) {
      if (among && !among.get(partition)?.has(fileId)) {continue;}
      const own = groups.get(partition) as Set<string> | undefined;
      if (own) {own.add(fileId);} else {groups.set(partition, new Set([fileId]));}
    }
    return snapshot.slices({ ...query, groups, signal });
  }

  private async findRecords({ keys, partitions, rows }: Wanted, among?: FileIds): Promise<Located> {
    const { snapshot, definitions, signal } = this;
    const { metadata } = snapshot;
    if (!metadata) {throw invalid('The table has no metadata table');}
    const places: { row: number; partition: string; fileId: string }[] = [];
    const take = (own: readonly number[], found: Awaited<ReturnType<typeof metadata.recordLocations>>): void => {
      for (const row of own) {
        const place = found.get(keys[row] as string);
        if (place) {places.push({ row, partition: place.partition, fileId: place.fileId });}
      }
    };
    if (await splitsRecordIndex(definitions, metadata)) {
      const byPartition = new Map<string, number[]>();
      if (partitions) {for (const row of rows) {put(byPartition, partitions[row] as string, row);}} else {
        for (const partition of await snapshot.partitions(signal)) {byPartition.set(partition, [...rows]);}
      }
      for (const [partition, own] of byPartition) {take(own, await metadata.recordLocations(own.map((row) => keys[row] as string), partition));}
    } else {take(rows, await metadata.recordLocations(rows.map((row) => keys[row] as string)));}
    const groups = new Map<string, Set<string>>();
    for (const { partition, fileId } of places) {
      if (among && !among.get(partition)?.has(fileId)) {continue;}
      const own = groups.get(partition);
      if (own) {own.add(fileId);} else {groups.set(partition, new Set([fileId]));}
    }
    const slices = new Map((await snapshot.slices({ groups, signal })).map((slice) => [`${slice.partition}\n${slice.fileId}`, slice]));
    const located = new Map<FileSlice, number[]>();
    for (const { row, partition, fileId } of places) {
      // An entry can outlive its file group.
      const slice = slices.get(`${partition}\n${fileId}`);
      if (slice) {put(located, slice, row);}
    }
    return located;
  }

  private async findInFiles({ keys, partitions, rows }: Wanted, among: FileIds | undefined, onlyLive: boolean): Promise<Located> {
    const all = await this.slicesOf(rows, partitions, among);
    if (all.length === 0) {return new Map();}
    const maps = new Map<string, KeyMap>();
    for (const row of rows) {
      const scope = partitions ? partitions[row] as string : '';
      let map = maps.get(scope);
      if (!map) {map = new Map(); maps.set(scope, map);}
      const key = keys[row] as string;
      const known = map.get(key);
      if (known === undefined) {map.set(key, row);} else if (typeof known === 'number') {map.set(key, [known, row]);} else {known.push(row);}
    }
    if (!this.settings.get('hoodie.index.type') && BucketIndex.made(all)) {
      throw invalid('The names of the file groups are those of a bucket index. Set hoodie.index.type=BUCKET and hoodie.bucket.index.num.buckets to what the table was written with');
    }
    const lookups = new Map(Array.from(maps, ([scope, map]) => [scope, new KeyLookup(map)]));
    const slices = await this.withinRange(all, lookups, partitions !== undefined);
    const found = await mapParallel(slices, 8, async (slice) => this.search(slice, lookups.get(partitions ? slice.partition : '') as KeyLookup<number | number[]>));
    return this.settle(new Map(slices.flatMap((slice, index) => (found[index] as number[]).length > 0 ? [[slice, found[index] as number[]] as const] : [])), keys, onlyLive);
  }

  /** Leaves out slices whose keys are all before or after the wanted ones. */
  private async withinRange(slices: FileSlice[], lookups: ReadonlyMap<string, KeyLookup<unknown>>, byPartition: boolean): Promise<FileSlice[]> {
    const { metadata, config, stored } = this.snapshot;
    const candidates = slices.filter(({ partition }) => lookups.has(byPartition ? partition : ''));
    const column = config.metaFields ? RECORD_KEY_FIELD : undefined;
    if (!column || !metadata?.has(MetadataPartition.columnStats) || candidates.length === 0) {return candidates;}
    const type = fieldOf(stored, column)?.type ?? 'string';
    const stats = await metadata.columnStats(candidates.flatMap(filesOf), [column]);
    return candidates.filter((slice) => {
      const wanted = lookups.get(byPartition ? slice.partition : '') as KeyLookup<unknown>;
      return filesOf(slice).some((file) => {
        const own = stats.get(`${file.partition}/${file.name}`)?.get(column);
        const range = own && statsRange(own, type);
        return typeof range?.min !== 'string' || typeof range.max !== 'string' || wanted.overlaps(range.min, range.max);
      });
    });
  }

  private async search(slice: FileSlice, wanted: KeyLookup<number | number[]>): Promise<number[]> {
    const { snapshot, merge, signal } = this;
    const found = new Set<number>();
    const places = slice.base && snapshot.config.type === 'merge-on-read' ? new Map<string, number>() : undefined;
    if (places) {this.places.set(slice, places);}
    const take = (keys: ColumnVector, placeOf?: (row: number) => number): void => {
      for (let row = 0; row < keys.length; row++) {
        const match = wanted.get(keys[row] as string);
        if (match === undefined) {continue;}
        if (places && placeOf) {
          const key = keys[row] as string;
          places.set(key, places.has(key) ? severalPlaces : placeOf(row));
        }
        if (typeof match === 'number') {found.add(match);} else {for (const one of match) {found.add(one);}}
      }
    };
    // A deleted row in the base file counts: its key comes back with a change to the same file group.
    if (slice.base && mightHold(await openBaseFile(snapshot.timeline, slice.base, { signal }), wanted.entries.keys(), wanted.entries.size)) {
      for await (const { keys, placeOf } of keyedRows(snapshot, { ...slice, logs: [] }, [], merge, signal, { among: wanted })) {take(keys, placeOf);}
    }
    if (!slice.base || slice.logs.length > 0 && (this.isBucketed || await logsHave(snapshot, slice, 'numInserts', signal))) {for await (const keys of sliceKeys(snapshot, slice, merge, signal, wanted)) {take(keys);}}
    return [...found];
  }

  /** A row that was deleted in one file group and written to another later is only in the later one. */
  private async settle(located: ReadonlyMap<FileSlice, number[]>, keys: readonly string[], onlyLive: boolean): Promise<Located> {
    if (!onlyLive && located.size < 2) {return located;}
    // Row numbers index the input keys. Only repeated matches need a second pass.
    const seen = new Uint8Array(keys.length);
    let needsCheck = false;
    for (const rows of located.values()) {
      for (const row of rows) {
        if (onlyLive || seen[row]) {seen[row] = 2; needsCheck = true;} else {seen[row] = 1;}
      }
    }
    if (!needsCheck) {return located;}
    const { snapshot, merge, signal } = this;
    const present = new Map<FileSlice, Set<number>>();
    const isPresent = new Uint8Array(keys.length);
    for (const [slice, rows] of located) {
      const doubtful = rows.filter((row) => seen[row] === 2);
      if (doubtful.length === 0) {continue;}
      const found = new Set<number>();
      if (slice.logs.length > 0) {
        const wanted = new Map<string, number[]>();
        for (const row of doubtful) {put(wanted, keys[row] as string, row);}
        for await (const own of sliceKeys(snapshot, slice, merge, signal)) {
          for (let index = 0; index < own.length; index++) {for (const row of wanted.get(own[index] as string) ?? []) {found.add(row);}}
        }
      } else {for (const row of doubtful) {found.add(row);}}
      present.set(slice, found);
      for (const row of found) {isPresent[row] = 1;}
    }
    const result = new Map<FileSlice, number[]>();
    const placed = new Uint8Array(keys.length);
    for (const [slice, rows] of located) {
      const own = rows.filter((row) => {
        if (seen[row] !== 2) {return true;}
        // Without a row anywhere, one place is as good as another.
        const isHere = isPresent[row] ? present.get(slice)?.has(row) === true : !onlyLive && !placed[row];
        if (isHere) {placed[row] = 1;}
        return isHere;
      });
      if (own.length > 0) {result.set(slice, own);}
    }
    return result;
  }
}

function put<Key>(map: Map<Key, number[]>, key: Key, row: number): void {
  const own = map.get(key);
  if (own) {own.push(row);} else {map.set(key, [row]);}
}

/** @internal Rejects changes to file groups that a pending clustering is about to replace. */
export function checkNotClustering(located: Iterable<FileSlice>, clustering: ReadonlyMap<string, string>): void {
  for (const { partition, fileId } of located) {
    const time = clustering.get(`${partition}\n${fileId}`);
    if (time !== undefined) {throw new HudiCommitConflictError(`Clustering ${time} is pending and includes the file group ${fileId} of the partition "${partition}"`);}
  }
}
