import { nextInstant } from './clock.js';
import type { CommitMetadata, WriteStat } from './commit-metadata.js';
import { corrupt } from './errors.js';
import { baseFileName, logFileName } from './file-names.js';
import { shardOf } from './hash.js';
import { writeHFile } from './hfile.js';
import type { HFileEntry } from './hfile.js';
import { compareUtf8 } from './bytes.js';
import { encodeDeleteBlock, encodeKeyedBlock, joinBlocks } from './log-write.js';
import { ALL_PARTITIONS_KEY, encodeMetadata, MetadataKind, metadataSchemaText } from './metadata-record.js';
import type { MetadataRecord } from './metadata-record.js';
import { indexGroupPrefix, METADATA_FOLDER } from './metadata-table.js';
import type { MetadataTable } from './metadata-table.js';
import { mapParallel } from './parallel.js';
import { markPartition } from './partition-files.js';
import { formatProperties } from './properties.js';
import { requireWritable } from './storage.js';
import type { WritableStorage } from './storage.js';
import { subStorage } from './sub-storage.js';
import { PROPERTIES_FILE, TableConfig, tableChecksum } from './table-config.js';
import { encodeUtf8 } from './text.js';
import { encodeCommit, noCommitDetails, TimelineWriter } from './timeline-write.js';

/** @internal Rows to put into a partition of the metadata table, and keys to take out of it. */
export interface IndexChanges {
  readonly partition: string;
  readonly records: ReadonlyMap<string, MetadataRecord>;
  readonly deleted?: ReadonlySet<string>;
  /** The part of a key that decides about its file group. */
  readonly shardKey?: ((key: string) => string) | undefined;
  /** For record indexes with file groups for each partition of the table: that partition. */
  readonly dataPartition?: string | undefined;
}

/** @internal A new partition of the metadata table. */
export interface IndexStart extends IndexChanges {
  readonly groups: number;
}

function groupId(index: number, partition: string, dataPartition?: string): string {
  return `${indexGroupPrefix(partition, dataPartition)}${String(index).padStart(4, '0')}-0`;
}

/** @internal */
export const token = '0-0-0';
const blockSize = 1 << 20;
/** Commits that build a part of the metadata table come before all others. */
const startInstant = (index: number): string => String(index).padStart(17, '0');

/** @internal What a commit says about a file with rows of the metadata table. */
export function indexStat(partition: string, fileId: string, name: string, size: number, rows: number): WriteStat {
  return {
    fileId, path: `${partition}/${name}`, partitionPath: partition, numWrites: rows, numDeletes: 0, numUpdateWrites: 0, numInserts: rows,
    totalWriteBytes: size, fileSizeInBytes: size,
  };
}

/** @internal A base file of the metadata table. The entries are sorted by key. */
export function encodeIndexFile(entries: Iterable<HFileEntry>): Promise<Uint8Array> {
  return writeHFile(entries, { compression: 'gzip', blockSize, fileInfo: new Map([['schema', encodeUtf8(metadataSchemaText)]]) });
}

/** Rows of a record index share one record for each file. */
function* encodeRecords(rows: readonly (readonly [string, MetadataRecord])[]): Generator<HFileEntry> {
  const encoded = new Map<MetadataRecord, Uint8Array>();
  for (const [key, record] of rows) {
    let value = encoded.get(record);
    if (!value) {
      value = encodeMetadata(record);
      if (encoded.size < 4096) {encoded.set(record, value);}
    }
    yield { key, value };
  }
}

/** @internal Settings of the metadata table that belongs to a table. */
export function metadataProperties(table: TableConfig): Map<string, string> {
  const version = String(table.version);
  const properties = new Map([
    ['hoodie.archivelog.folder', 'history'], ['hoodie.compaction.payload.class', 'org.apache.hudi.metadata.HoodieMetadataPayload'],
    ['hoodie.datasource.write.drop.partition.columns', 'false'], ['hoodie.populate.meta.fields', 'false'], ['hoodie.record.merge.mode', 'CUSTOM'],
    ['hoodie.record.merge.strategy.id', '00000000-0000-0000-0000-000000000000'], ['hoodie.table.base.file.format', 'HFILE'],
    ['hoodie.table.initial.version', version], ['hoodie.table.keygenerator.type', 'HOODIE_TABLE_METADATA'],
    ['hoodie.table.name', `${table.name}_metadata`], ['hoodie.table.recordkey.fields', 'key'],
    ['hoodie.table.timeline.timezone', table.zone.toUpperCase()], ['hoodie.table.type', 'MERGE_ON_READ'], ['hoodie.table.version', version],
    ['hoodie.timeline.history.path', 'history'], ['hoodie.timeline.layout.version', '2'], ['hoodie.timeline.path', 'timeline'],
  ]);
  return properties.set('hoodie.table.checksum', tableChecksum(properties));
}

/** @internal The rows that list a table's files: `sizes` has the size of each file of a partition, or undefined for one that is gone. */
export function fileListRecords(sizes: ReadonlyMap<string, ReadonlyMap<string, number | undefined>>, gone: ReadonlySet<string> = new Set()): Map<string, MetadataRecord> {
  const name = (partition: string): string => partition === '' ? '.' : partition;
  const records = new Map<string, MetadataRecord>();
  for (const [partition, files] of sizes) {
    records.set(name(partition), {
      kind: MetadataKind.files, files: new Map(Array.from(files, ([file, size]) => [file, { size: size ?? 0, deleted: size === undefined }])),
    });
  }
  return records.set(ALL_PARTITIONS_KEY, {
    kind: MetadataKind.allPartitions,
    files: new Map(Array.from(new Set([...sizes.keys(), ...gone]), (partition) => [name(partition), { size: 0, deleted: gone.has(partition) }])),
  });
}

/** @internal Writes to the table inside a table that lists its files and holds its indexes. Callers hold the table's lock. */
export class MetadataWriter {
  readonly storage: WritableStorage;
  readonly timeline: TimelineWriter;

  constructor(storage: WritableStorage, config: TableConfig) {
    this.storage = requireWritable(subStorage(storage, METADATA_FOLDER));
    this.timeline = new TimelineWriter(this.storage, new TableConfig(metadataProperties(config)));
  }

  get config(): TableConfig {return this.timeline.config;}

  /** Creates the metadata table, with its first partitions. */
  async create(starts: readonly IndexStart[]): Promise<void> {
    await this.storage.replace(PROPERTIES_FILE, formatProperties(this.config.properties, 'Written by hudi-typescript'));
    await this.start(starts, new Set());
  }

  /** Adds partitions. `used` are the instants that the metadata table has or had. */
  async start(starts: readonly IndexStart[], used: ReadonlySet<string>): Promise<void> {
    let index = 0;
    for (const partition of new Set(starts.map((start) => start.partition))) {
      while (used.has(startInstant(index))) {index++;}
      const instant = startInstant(index++);
      await this.begin(instant);
      await markPartition(this.storage, partition, instant);
      const stats: WriteStat[] = [];
      for (const { records, groups, shardKey = (key: string) => key, dataPartition } of starts.filter((start) => start.partition === partition)) {
        const shards: [string, MetadataRecord][][] = Array.from({ length: groups }, () => []);
        for (const entry of records) {(shards[shardOf(shardKey(entry[0]), groups)] as [string, MetadataRecord][]).push(entry);}
        stats.push(...await mapParallel(shards, 4, async (rows, shard) => {
          const fileId = groupId(shard, partition, dataPartition);
          const name = baseFileName(fileId, token, instant, 'hfile');
          const contents = await encodeIndexFile(encodeRecords(rows.sort(([left], [right]) => compareUtf8(left, right))));
          await this.storage.replace(`${partition}/${name}`, contents);
          return { ...indexStat(partition, fileId, name, contents.length, rows.length), baseFile: name };
        }));
      }
      await this.finish(instant, new Map([[partition, stats]]));
    }
  }

  private async begin(instant: string): Promise<void> {
    await this.timeline.request(instant, 'deltacommit');
    await this.timeline.start(instant, 'deltacommit', encodeCommit('deltacommit', { ...noCommitDetails, operation: 'UPSERT' }));
  }

  private finish(instant: string, stats: CommitMetadata['stats']): Promise<void> {
    return this.timeline.complete(instant, 'deltacommit', nextInstant(this.config.zone), encodeCommit('deltacommit', { ...noCommitDetails, operation: 'UPSERT', stats }));
  }

  /** Takes back what an unfinished commit of the table left in the metadata table. */
  async undo(instant: string, partitions: readonly string[]): Promise<void> {
    const { storage, config } = this;
    const files = (await storage.list(config.timelineFolder)).map(({ name }) => name).filter((name) => name.startsWith(`${instant}_`) || name.startsWith(`${instant}.`));
    if (files.length === 0) {return;}
    // Readers stop using the rows before they are gone. The requested file goes last, so an interrupted removal can go on.
    const removeAll = async (test: (name: string) => boolean): Promise<void> => {
      for (const name of files.filter(test)) {await storage.remove(`${config.timelineFolder}/${name}`);}
    };
    await removeAll((name) => name.includes('_'));
    await mapParallel(partitions, 8, async (partition) => {
      for (const { name } of await storage.list(partition)) {
        if (name.startsWith('.') && name.includes(`_${instant}.log.`)) {await storage.remove(`${partition}/${name}`);}
      }
    });
    await removeAll((name) => name.endsWith('.inflight'));
    await removeAll((name) => name.endsWith('.requested'));
  }

  /** Records what one commit of the table changed. */
  async commit(instant: string, changes: readonly IndexChanges[], table: MetadataTable): Promise<void> {
    if (table.timeline.has(instant)) {await this.undo(instant, table.partitions);}
    await this.begin(instant);
    const writes: { partition: string; fileId: string; records: Map<string, Uint8Array>; deleted: string[] }[] = [];
    for (const change of changes) {
      const { partition, records, deleted, shardKey = (key) => key, dataPartition } = change;
      const groups = await this.groupsOf(table, partition, dataPartition);
      const shards = groups.map((fileId) => ({ partition, fileId, records: new Map<string, Uint8Array>(), deleted: [] as string[] }));
      const shard = (key: string): (typeof shards)[number] => shards[shardOf(shardKey(key), shards.length)] as (typeof shards)[number];
      for (const [key, record] of records) {shard(key).records.set(key, encodeMetadata(record));}
      for (const key of deleted ?? []) {if (!records.has(key)) {shard(key).deleted.push(key);}}
      writes.push(...shards.filter((one) => one.records.size > 0 || one.deleted.length > 0));
    }
    const stats = new Map<string, WriteStat[]>();
    for (const partition of new Set(writes.map((write) => write.partition))) {
      stats.set(partition, []);
      await markPartition(this.storage, partition, instant);
    }
    await mapParallel(writes, 8, async ({ partition, fileId, records, deleted }) => {
      const blocks: Uint8Array[] = [];
      if (records.size > 0) {blocks.push(await encodeKeyedBlock(instant, metadataSchemaText, records, 'gzip'));}
      if (deleted.length > 0) {blocks.push(encodeDeleteBlock(instant, deleted.map((key) => ({ key, partition }))));}
      const contents = joinBlocks(blocks);
      const name = logFileName(fileId, instant, 1, token);
      await this.storage.replace(`${partition}/${name}`, contents);
      (stats.get(partition) as WriteStat[]).push({
        ...indexStat(partition, fileId, name, contents.length, records.size), numInserts: 0, numUpdateWrites: records.size, numDeletes: deleted.length,
        logVersion: 1, logOffset: 0, logFiles: [name],
      });
    });
    await this.finish(instant, stats);
  }

  private async groupsOf(table: MetadataTable, partition: string, dataPartition?: string): Promise<string[]> {
    const slices = dataPartition === undefined ? await table.groups(partition) : await table.partitionGroups(partition, dataPartition);
    if (slices.length > 0) {return slices.map(({ fileId }) => fileId);}
    if (dataPartition === undefined) {throw corrupt(`The metadata table lists the partition ${partition}, which has no files`);}
    return [groupId(0, partition, dataPartition)];
  }
}
