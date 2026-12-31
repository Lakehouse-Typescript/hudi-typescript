import { keyFilter } from './base-file-write.js';
import { openBaseFile } from './base-file.js';
import { BLOOM_FILTER_FOOTER_KEY, BLOOM_FILTER_TYPE_FOOTER_KEY, OLD_BLOOM_FILTER_FOOTER_KEY } from './bloom-filter.js';
import { joinSummaries, toColumnStats } from './column-stats.js';
import { statsVersion } from './create-table.js';
import { HudiError, UnsupportedHudiFeatureError } from './errors.js';
import { expressionIndex, fileRecord, readExpressions } from './expression-index.js';
import type { FileEntry } from './expression-index.js';
import type { BaseFile, LogFile } from './file-names.js';
import { filesOf } from './file-view.js';
import type { FileSlice } from './file-view.js';
import type { IndexDefinitions } from './index-definitions.js';
import { statisticsFields } from './index-update.js';
import { bloomFilterKey, columnStatsKey, expressionPartitionKey, instantMillis, MetadataKind, partitionName, partitionStatsKey } from './metadata-record.js';
import type { MetadataRecord } from './metadata-record.js';
import { MetadataPartition } from './metadata-table.js';
import { fileListRecords } from './metadata-write.js';
import type { IndexStart } from './metadata-write.js';
import { mapParallel } from './parallel.js';
import type { ColumnSummary } from './parquet-write.js';
import type { RowMerge } from './scan.js';
import { sliceReader } from './scan.js';
import type { HudiField } from './schema.js';
import { readEntries, secondaryEntry, secondaryIndex } from './secondary-index.js';
import type { Settings } from './settings.js';
import type { Snapshot } from './snapshot.js';
import { sliceKeys } from './tagging.js';
import { encodeUtf8 } from './text.js';

type DataFile = BaseFile | LogFile;

/** @internal The table that indexes are built for. */
export interface IndexSource {
  readonly now: Snapshot;
  /** With the partitions of the metadata table that are to be there. */
  readonly settings: Settings;
  readonly definitions: IndexDefinitions;
}

/** @internal The files of completed commits, by partition. */
export async function completedFiles({ now }: Pick<IndexSource, 'now'>, signal?: AbortSignal): Promise<Map<string, DataFile[]>> {
  const files = new Map<string, DataFile[]>();
  const listed = await now.files(signal);
  await now.timeline.loadCompletionTimes(listed);
  for (const file of listed) {
    if (!now.timeline.isCompleted(file.instant)) {continue;}
    const own = files.get(file.partition);
    if (own) {own.push(file);} else {files.set(file.partition, [file]);}
  }
  return files;
}

/** @internal How many file groups an index with an entry for each row gets. */
export function groupCount(settings: Settings, rows: number, byPartition = false): number {
  const number = (name: string, older: string, fallback: number): number =>
    settings.number(`hoodie.metadata.${name}.filegroup.count`, settings.number(`hoodie.metadata.${older}.filegroup.count`, fallback, 1), 1);
  const [least, most] = byPartition
    ? [number('record.level.index.min', 'partitioned.record.index.min', 1), number('record.level.index.max', 'partitioned.record.index.max', 10)]
    : [number('global.record.level.index.min', 'record.index.min', 10), number('global.record.level.index.max', 'record.index.max', 10_000)];
  const growth = settings.number('hoodie.metadata.record.index.growth.factor', 2);
  const rowsPerGroup = Math.floor(settings.number('hoodie.metadata.record.index.max.filegroup.size', 1 << 30, 1) / 48);
  return Math.max(least, Math.min(most, Math.floor(Math.ceil(rows * growth) / rowsPerGroup)));
}

/** @internal Builds indexes from the files of a table. What it learned from a file, it knows when it builds them again. */
export class IndexBuilder {
  private readonly summaries = new Map<string, Promise<readonly (ColumnSummary | undefined)[]>>();
  private readonly filters = new Map<string, Promise<MetadataRecord>>();
  private readonly keys = new Map<string, Promise<readonly string[]>>();
  private readonly entries = new Map<string, Promise<ReadonlySet<string>>>();
  private readonly results = new Map<string, Promise<FileEntry>>();

  /** `uniqueKeys` rejects keys that a new record index could not tell apart. */
  constructor(private readonly merge: RowMerge | undefined, private readonly signal: AbortSignal | undefined, private readonly uniqueKeys = false) {}

  async build(names: readonly string[], source: IndexSource): Promise<IndexStart[]> {
    const files = await completedFiles(source, this.signal);
    const starts: IndexStart[] = [];
    // Hudi expects the list of files to be there first.
    for (const name of [...names].sort((left, right) => Number(right === MetadataPartition.files) - Number(left === MetadataPartition.files))) {
      this.signal?.throwIfAborted();
      starts.push(...await this.start(name, source, files));
    }
    return starts;
  }

  private async start(partition: string, source: IndexSource, files: ReadonlyMap<string, readonly DataFile[]>): Promise<IndexStart[]> {
    const { settings } = source;
    switch (partition) {
      case MetadataPartition.files: {
        const sizes = new Map(Array.from(files, ([name, own]) => [name, new Map(own.map((file) => [file.name, file.size]))]));
        return [{ partition, groups: 1, records: fileListRecords(sizes) }];
      }
      case MetadataPartition.columnStats:
        return [{ partition, groups: settings.number('hoodie.metadata.index.column.stats.file.group.count', 2, 1), records: await this.columnStats(source, files) }];
      case MetadataPartition.partitionStats:
        return [{ partition, groups: settings.number('hoodie.metadata.index.partition.stats.file.group.count', 1, 1), records: await this.partitionStats(source) }];
      case MetadataPartition.bloomFilters:
        return [{ partition, groups: settings.number('hoodie.metadata.index.bloom.filter.file.group.count', 4, 1), records: await this.bloomFilters(source, files) }];
      case MetadataPartition.recordIndex: return this.recordIndex(source, files.keys());
      default:
        if (partition.startsWith(MetadataPartition.secondaryIndex)) {return [await this.secondaryIndex(partition, source)];}
        if (partition.startsWith(MetadataPartition.expressionIndex)) {return [await this.expressionIndex(partition, source)];}
        throw new UnsupportedHudiFeatureError(`There is no way to build the index ${partition}`);
    }
  }

  private async secondaryIndex(partition: string, { now, settings, definitions }: IndexSource): Promise<IndexStart> {
    const definition = definitions.require(partition);
    const index = secondaryIndex(definition, now.stored.fields);
    const records = new Map<string, MetadataRecord>();
    const found = await mapParallel(await now.slices({ signal: this.signal }), 4, (slice) => {
      const key = [JSON.stringify(definition), slice.base?.path ?? '', ...slice.logs.map(({ path }) => path)].join('\n');
      let entries = this.entries.get(key);
      if (!entries) {
        const own = new Set<string>();
        entries = readEntries(now, slice, [index], this.merge, this.signal, (_, entry) => {own.add(entry);}).then(() => own);
        this.entries.set(key, entries);
      }
      return entries;
    });
    for (const own of found) {for (const entry of own) {records.set(entry, secondaryEntry);}}
    return { partition, records, groups: groupCount(settings, records.size), shardKey: index.shardKey };
  }

  /** Has entries for the newest files, as those are what readers look at. */
  private async expressionIndex(partition: string, { now, settings, definitions }: IndexSource): Promise<IndexStart> {
    const definition = definitions.require(partition);
    const index = expressionIndex(definition, now.stored.fields, settings);
    const { field, version, kind } = index;
    const records = new Map<string, MetadataRecord>();
    const totals = new Map<string, ColumnSummary>();
    await mapParallel(await now.slices({ signal: this.signal }), 8, async (slice) => {
      const folder = slice.partition;
      for (const file of filesOf(slice)) {
        const key = `${JSON.stringify(definition)}\n${file.path}`;
        let result = this.results.get(key);
        if (!result) {
          result = readExpressions(now, file, [index], this.signal).then(([own]) => own);
          this.results.set(key, result);
        }
        const entry = await result;
        if (!entry) {continue;}
        const [name, record] = fileRecord(index, file, entry, file.instant);
        records.set(name, record);
        if (kind === 'bloom') {continue;}
        const known = totals.get(folder);
        totals.set(folder, known ? joinSummaries(field, known, entry as ColumnSummary) : entry as ColumnSummary);
      }
    });
    for (const [folder, total] of totals) {
      records.set(expressionPartitionKey(folder, field.name), { kind: MetadataKind.partitionStats, stats: toColumnStats(partitionName(folder), field, total, version, true) });
    }
    return { partition, records, groups: settings.number('hoodie.metadata.index.expression.file.group.count', 2, 1) };
  }

  private fields({ now, settings, definitions }: IndexSource): HudiField[] {
    return statisticsFields(settings.config, now.schema, definitions, settings);
  }

  /** The columns of a file. The key says which columns were asked for, as they can change between two builds. */
  private summarize({ now }: IndexSource, fields: readonly HudiField[], file: DataFile): Promise<readonly (ColumnSummary | undefined)[]> {
    const key = `${file.path}\n${JSON.stringify(fields)}`;
    let summary = this.summaries.get(key);
    if (!summary) {
      summary = sliceReader(now, fields, { merge: this.merge, signal: this.signal }).summarize(file);
      this.summaries.set(key, summary);
    }
    return summary;
  }

  private async columnStats(source: IndexSource, files: ReadonlyMap<string, readonly DataFile[]>): Promise<Map<string, MetadataRecord>> {
    const fields = this.fields(source);
    const version = statsVersion(source.settings.config, source.definitions);
    const all = [...files.values()].flat().filter((file) => !(file.kind === 'log' && file.cdc));
    const records = new Map<string, MetadataRecord>();
    await mapParallel(all, 8, async (file) => {
      const summaries = await this.summarize(source, fields, file);
      for (const [slot, field] of fields.entries()) {
        const summary = summaries[slot];
        if (summary) {records.set(columnStatsKey(file.partition, file.name, field.name), { kind: MetadataKind.columnStats, stats: toColumnStats(file.name, field, summary, version) });}
      }
    });
    return records;
  }

  private async partitionStats(source: IndexSource): Promise<Map<string, MetadataRecord>> {
    const fields = this.fields(source);
    const version = statsVersion(source.settings.config, source.definitions);
    const totals = new Map<string, (ColumnSummary | undefined)[]>();
    await mapParallel(await source.now.slices({ signal: this.signal }), 8, async (slice) => {
      const { partition } = slice;
      for (const file of filesOf(slice)) {
        const summaries = await this.summarize(source, fields, file);
        const known = totals.get(partition);
        totals.set(partition, fields.map((field, slot) => {
          const [total, next] = [known?.[slot], summaries[slot]];
          return total && next ? joinSummaries(field, total, next) : total ?? next;
        }));
      }
    });
    return new Map([...totals].flatMap(([partition, own]) => fields.flatMap((field, slot) => {
      const total = own[slot];
      return total ? [[partitionStatsKey(partition, field.name), {
        kind: MetadataKind.partitionStats, stats: toColumnStats(partitionName(partition), field, total, version, true),
      }] as const] : [];
    })));
  }

  private async bloomFilters(source: IndexSource, files: ReadonlyMap<string, readonly DataFile[]>): Promise<Map<string, MetadataRecord>> {
    const bases = [...files.values()].flat().filter((file) => file.kind === 'base');
    return new Map(await mapParallel(bases, 8, async (file) => {
      let filter = this.filters.get(file.path);
      if (!filter) {
        filter = this.bloomFilter(source, file);
        this.filters.set(file.path, filter);
      }
      return [bloomFilterKey(file.partition, file.name), await filter] as const;
    }));
  }

  private async bloomFilter({ now, settings }: IndexSource, file: BaseFile): Promise<MetadataRecord> {
    const { merge, signal } = this;
    const stored = await openBaseFile(now.timeline, file, { signal });
    const record = (type: string, text: string): MetadataRecord =>
      ({ kind: MetadataKind.bloomFilter, bloomFilter: { type, instant: file.instant, bytes: encodeUtf8(text), deleted: false } });
    const text = stored.property(BLOOM_FILTER_FOOTER_KEY) ?? stored.property(OLD_BLOOM_FILTER_FOOTER_KEY);
    if (text !== undefined) {return record(stored.property(BLOOM_FILTER_TYPE_FOOTER_KEY) ?? 'SIMPLE', text);}
    const filter = keyFilter(settings);
    for await (const keys of sliceKeys(now, { ...file, logs: [], base: file }, merge, signal)) {
      for (let row = 0; row < keys.length; row++) {filter.add(keys[row] as string);}
    }
    return record(filter.type, filter.serialize());
  }

  /** The keys of a slice's rows. */
  private keysOf(now: Snapshot, slice: FileSlice): Promise<readonly string[]> {
    const { merge, signal } = this;
    const files = [slice.base?.path ?? '', ...slice.logs.map(({ path }) => path)].join('\n');
    let keys = this.keys.get(files);
    if (!keys) {
      keys = (async () => {
        const found: string[] = [];
        for await (const part of sliceKeys(now, slice, merge, signal)) {for (let row = 0; row < part.length; row++) {found.push(part[row] as string);}}
        return found;
      })();
      this.keys.set(files, keys);
    }
    return keys;
  }

  private async recordIndex({ now, settings, definitions }: IndexSource, listed: Iterable<string>): Promise<IndexStart[]> {
    const partition = MetadataPartition.recordIndex;
    const byPartition = definitions.get(partition)?.options.isPartitioned === 'true';
    // Spark adds groups only for partitions that are not in the listing yet, so those without rows need theirs now.
    const parts = new Map<string, Map<string, MetadataRecord>>(Array.from(byPartition ? listed : [''], (name) => [name, new Map()]));
    const slices = await now.slices({ signal: this.signal });
    const found = await mapParallel(slices, 4, (slice) => this.keysOf(now, slice));
    for (const [index, slice] of slices.entries()) {
      const { partition: from, fileId, instant, base } = slice;
      const record = { kind: MetadataKind.recordIndex, location: { partition: from, fileId, instantMs: instantMillis(base?.instant ?? instant, now.config.zone) } };
      const name = byPartition ? from : '';
      let records = parts.get(name);
      if (!records) {records = new Map(); parts.set(name, records);}
      for (const key of found[index] ?? []) {
        if (this.uniqueKeys && records.has(key)) {
          const place = byPartition ? `the partition ${JSON.stringify(from)}` : 'the table';
          throw new HudiError('INVALID_OPERATION', `A record index needs keys that are unique in ${place}. ${JSON.stringify(key)} belongs to several rows`);
        }
        records.set(key, record);
      }
    }
    return Array.from(parts, ([dataPartition, records]) => ({
      partition, records, groups: groupCount(settings, records.size, byPartition), ...(byPartition && { dataPartition }),
    }));
  }
}
