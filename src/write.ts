import { BaseFileFormat } from './base-file-write.js';
import { BucketIndex } from './bucket-index.js';
import { pendingClusterings } from './conflicts.js';
import { GroupWriter, NewFiles, RowQueue } from './data-writer.js';
import type { ChangedGroup, Edits, LogChanges, Probe, RewriteOptions, StoredBatch } from './data-writer.js';
import type { AddedKeys, Draft, RemovedKeys, WrittenFile } from './draft.js';
import { invalid } from './errors.js';
import { groupKey, pendingCompactions } from './file-view.js';
import type { FileSlice } from './file-view.js';
import { statisticsFields } from './index-update.js';
import { keyGenerator } from './key-generator.js';
import type { KeyGenerator } from './key-generator.js';
import { KeyLookup } from './key-lookup.js';
import { Merger } from './merge.js';
import type { Change } from './merge.js';
import { MetadataPartition } from './metadata-table.js';
import { mapParallel } from './parallel.js';
import type { ProgressCallback } from './progress.js';
import { customMerge } from './scan.js';
import type { RowMerge } from './scan.js';
import { RECORD_KEY_FIELD } from './schema.js';
import type { HudiField } from './schema.js';
import { noPlace } from './slice-reader.js';
import { checkNotClustering, chooseIndex, keysDeletedInLogs, logsHave, RowFinder, severalPlaces, sliceKeys } from './tagging.js';
import type { IndexChoice } from './tagging.js';
import type { Transaction } from './transaction.js';
import type { WriteBatch } from './write-batch.js';
import type { WriteContext } from './write-context.js';

/** @internal What happens to one file group. */
export interface GroupEdit {
  /** Rows of the batch, as updates or deletes that follow the merge rules of the table. */
  readonly rows: number[];
  /** Keys of rows that go in any case. */
  readonly removals: Set<string>;
}

const parallelFiles = 4;

/** @internal Turns rows and changes into data files. */
export class TableWriter {
  readonly format: BaseFileFormat;
  readonly generator: KeyGenerator;
  readonly groups: GroupWriter;
  readonly fresh: NewFiles;
  readonly finder: RowFinder;
  /** Merges rows of a batch. */
  readonly merger: Merger;
  private readonly files: WrittenFile[] = [];
  private readonly added: AddedKeys[] = [];
  private readonly removed: RemovedKeys[] = [];
  private readonly buckets: BucketIndex | undefined;
  /** Merges rows of a file, which have the meta columns in front. */
  private readonly storedMerger: Merger;
  private readonly hasRecordIndex: boolean;
  /** Whether log files say where the rows are that they change. */
  private readonly usesPlaces: boolean;
  /** Groups that got a file already. A commit has one for each at most. */
  private readonly touched = new Set<string>();
  private rowsWritten = 0;

  private constructor(
    readonly transaction: Transaction, readonly index: IndexChoice, private readonly merge: RowMerge | undefined, private readonly uniqueKeys: boolean,
    private readonly clustering: ReadonlyMap<string, string>, private readonly compacting: ReadonlySet<string>, private readonly onProgress: ProgressCallback | undefined,
  ) {
    const { settings, config, snapshot, definitions, signal } = transaction;
    const { schema } = snapshot;
    this.format = new BaseFileFormat(settings, schema, statisticsFields(config, schema, definitions, settings));
    this.generator = keyGenerator(config, schema.fields, settings.get);
    this.hasRecordIndex = config.writtenMetadataPartitions.includes(MetadataPartition.recordIndex);
    this.usesPlaces = settings.flag('hoodie.write.record.positions', true);
    this.groups = new GroupWriter(transaction, this.format, merge);
    this.buckets = index.kind === 'buckets' ? new BucketIndex(settings) : undefined;
    const { buckets } = this;
    this.fresh = new NewFiles(transaction, this.format, this.hasRecordIndex, buckets && ((key) => BucketIndex.prefix(buckets.bucketOf(key))));
    this.finder = new RowFinder(snapshot, settings, definitions, merge, signal);
    const rules = config.mergeRules();
    const custom = merge && customMerge(merge);
    this.merger = new Merger(rules, schema.fields, custom?.(schema.fields));
    this.storedMerger = new Merger(rules, this.groups.stored, custom?.(this.groups.stored));
  }

  static async for(transaction: Transaction, { merge, uniqueKeys = false }: Pick<WriteContext, 'merge' | 'uniqueKeys'>, onProgress?: ProgressCallback): Promise<TableWriter> {
    const { settings, snapshot, definitions, signal } = transaction;
    if (snapshot.schema.fields.length === 0) {throw invalid('The table has no columns yet. Create it with a schema');}
    const [index, clustering, compactions] = await Promise.all([
      chooseIndex(settings, snapshot, definitions), pendingClusterings(snapshot.timeline, signal), pendingCompactions(snapshot.timeline, signal),
    ]);
    return new TableWriter(transaction, index, merge, uniqueKeys, clustering, new Set(compactions.keys()), onProgress);
  }

  get fields(): readonly HudiField[] {return this.format.schema.fields;}

  private report(files: number, rows: number): void {
    this.rowsWritten += rows;
    this.onProgress?.({ operation: 'write', phase: 'writing', filesProcessed: files, rowsProcessed: this.rowsWritten });
  }

  private storedValues(batch: WriteBatch, row: number, partition: string): unknown[] {
    return [...this.groups.metaWidth > 0 ? [this.transaction.instant, null, batch.keys[row], partition, null] : [], ...batch.values(row)];
  }

  /** A row of the batch, as the merge rules see it next to a row of a file. */
  private change(batch: WriteBatch, row: number, partition: string): Change {
    const own = this.storedMerger.row(this.storedValues(batch, row, partition));
    return batch.deleted.has(row) ? { ...own, deleted: true } : own;
  }

  private async rewrite(slice: FileSlice, edit: (batch: StoredBatch) => Edits, options?: RewriteOptions): Promise<void> {
    this.touched.add(groupKey(slice.partition, slice.fileId));
    this.take(slice, await this.groups.rewrite(slice, edit, options));
  }

  private take({ partition, fileId }: FileSlice, changed: ChangedGroup | undefined): void {
    if (!changed) {return;}
    this.files.push(changed.file);
    if (this.hasRecordIndex) {
      if (changed.removed.length > 0) {this.removed.push({ partition, keys: changed.removed });}
      if (changed.added.length > 0) {this.added.push({ partition, fileId, keys: changed.added });}
    }
    this.report(this.files.length, changed.file.stat.numWrites);
  }

  /** Rewrites a group with the rules of the table. Rows whose key is not in the group come at its end. */
  private rewriteMerged(slice: FileSlice, batch: WriteBatch, { rows, removals }: GroupEdit, queue: RowQueue | undefined): Promise<void> {
    const { storedMerger } = this;
    const edits = new Map<string, number | null>(Array.from(removals, (key) => [key, null]));
    for (const row of rows) {edits.set(batch.keys[row] as string, row);}
    const lookup = new KeyLookup(edits);
    const left = new Set(rows);
    const probe: Probe = edits.size === 0 ? { touches: () => false } : {
      among: lookup,
      touches: ({ rows: count, keys }) => {
        for (let at = 0; at < count; at++) {if (lookup.get(keys[at] as string) !== undefined) {return true;}}
        return false;
      },
    };
    return this.rewrite(slice, ({ rows: count, columns, keys }) => {
      const changed = new Map<number, readonly unknown[] | null>();
      if (edits.size === 0) {return changed;}
      for (let at = 0; at < count; at++) {
        const row = lookup.get(keys[at] as string);
        if (row === undefined) {continue;}
        if (row === null) {changed.set(at, null); continue;}
        left.delete(row);
        const older = columns.map((column) => column[at]);
        const result = storedMerger.apply(older, this.change(batch, row, slice.partition));
        if (result !== older) {changed.set(at, result);}
      }
      return changed;
    }, { queue, probe, rest: () => new RowQueue(batch, [...left].filter((row) => !batch.deleted.has(row))) });
  }

  /** Appends changes to a group's log. */
  private async log(slice: FileSlice, batch: WriteBatch, changes: LogChanges): Promise<void> {
    const { partition, fileId } = slice;
    const { rows, removals } = changes;
    this.touched.add(groupKey(partition, fileId));
    const gone = this.hasRecordIndex ? await this.deletedKeys(slice, batch, rows) : [];
    this.files.push(await this.groups.append(slice, batch, changes));
    if (this.hasRecordIndex) {
      if (removals.length > 0 || gone.length > 0) {this.removed.push({ partition, keys: [...removals, ...gone] });}
      // Other ways to find rows can bring a deleted key back, which the index does not have any more.
      if (this.index.kind !== 'records') {
        const keys = rows.filter((row) => !batch.deleted.has(row)).map((row) => batch.keys[row] as string);
        if (keys.length > 0) {this.added.push({ partition, fileId, keys });}
      }
    }
    this.report(this.files.length, rows.length + removals.length);
  }

  /** Whether live rows of a group share one of these keys. Without keys, whether any rows of its base file share one. */
  private async hasTwins(slice: FileSlice, keys?: readonly string[]): Promise<boolean> {
    const { transaction: { snapshot, signal }, merge } = this;
    const seen = new Set<string>();
    const among = keys && new KeyLookup(new Map(keys.map((key) => [key, true])));
    for await (const own of sliceKeys(snapshot, among ? slice : { ...slice, logs: [] }, merge, signal, among)) {
      for (let at = 0; at < own.length; at++) {
        const key = own[at] as string;
        if (among && !among.get(key)) {continue;}
        if (seen.has(key)) {return true;}
        seen.add(key);
      }
    }
    return false;
  }

  /**
   * Appends changes to single rows to a group's log. Returns false, and leaves the group alone, if that takes a new base file: most readers
   * find the row of a change by its key, so a log cannot be about rows that share theirs with others.
   */
  async logRows(slice: FileSlice, batch: WriteBatch, changes: LogChanges): Promise<boolean> {
    checkNotClustering([slice], this.clustering);
    const keys = [...changes.removals, ...changes.rows.map((row) => batch.keys[row] as string)];
    return !await this.hasTwins(slice, keys) && this.logPlaced(slice, batch, changes);
  }

  /** Appends changes to the rows with some keys. Returns false where that takes a new base file. */
  private async logKeys(slice: FileSlice, batch: WriteBatch, { rows, removals: gone }: GroupEdit): Promise<boolean> {
    const removals = [...gone];
    const known = this.finder.places.get(slice);
    if (!known) {
      // A partition move or an overwrite can put two occurrences of a key in one bucket.
      if (this.buckets && !this.uniqueKeys) {return this.logRows(slice, batch, { rows, removals });}
      await this.log(slice, batch, { rows, removals });
      return true;
    }
    const find = (key: string): number => known.get(key) ?? noPlace;
    const places = { rows: rows.map((row) => find(batch.keys[row] as string)), removals: removals.map(find) };
    return !places.rows.includes(severalPlaces) && !places.removals.includes(severalPlaces) && this.logPlaced(slice, batch, { rows, removals, places });
  }

  /** Readers keep rows that share a key apart as long as every change in a log has its place. The first one without ends that. */
  private async logPlaced(slice: FileSlice, batch: WriteBatch, { rows, removals, places }: LogChanges): Promise<boolean> {
    const isPlaced = this.usesPlaces && places !== undefined && !places.rows.includes(noPlace) && !places.removals.includes(noPlace);
    if (!isPlaced && places && slice.logs.length > 0 && await this.hasTwins(slice)) {return false;}
    await this.log(slice, batch, { rows, removals, places: isPlaced ? places : undefined });
    return true;
  }

  /**
   * What of an edit can go into the log of a group. Rows whose keys the log deletes would compete there with the deleted ones that are
   * still in the base file, so nothing can if some of them come back. Deletes of such keys have nothing to do.
   */
  private async loggable(slice: FileSlice, batch: WriteBatch, edit: GroupEdit): Promise<GroupEdit | undefined> {
    const { transaction: { snapshot, signal }, merge, index, compacting } = this;
    if (!this.groups.canLogDeletes(batch, edit.rows)) {return undefined;}
    if (index.kind === 'records' || compacting.has(groupKey(slice.partition, slice.fileId)) || !await logsHave(snapshot, slice, 'numDeletes', signal)) {return edit;}
    const deleted = await keysDeletedInLogs(snapshot, slice, signal);
    const absent = new Set(edit.rows.map((row) => batch.keys[row] as string).filter((key) => deleted.has(key)));
    if (absent.size === 0) {return edit;}
    for await (const keys of sliceKeys(snapshot, slice, merge, signal)) {for (let at = 0; at < keys.length; at++) {absent.delete(keys[at] as string);}}
    const rows = edit.rows.filter((row) => !absent.has(batch.keys[row] as string));
    return edit.rows.some((row) => absent.has(batch.keys[row] as string) && !batch.deleted.has(row)) ? undefined : { ...edit, rows };
  }

  /** The keys of deletes that take a row away, rather than lose to a row with a higher ordering. */
  private async deletedKeys(slice: FileSlice, batch: WriteBatch, rows: readonly number[]): Promise<string[]> {
    const deletes = new Map(rows.filter((row) => batch.deleted.has(row)).map((row) => [batch.keys[row] as string, row]));
    if (deletes.size === 0) {return [];}
    const { transaction: { config }, merge, groups } = this;
    const rules = config.mergeRules();
    if (rules.mode === 'commit-time') {return [...deletes.keys()];}
    const needed = new Set([RECORD_KEY_FIELD, ...config.recordKeyFields, ...Merger.requiredColumns(rules)].map((name) => name.split('.')[0]));
    const slots = groups.stored.flatMap(({ name }, slot) => rules.mode === 'custom' || needed.has(name) ? [slot] : []);
    const fields = slots.map((slot) => groups.stored[slot] as HudiField);
    const merger = new Merger(rules, fields, merge && customMerge(merge)(fields));
    const gone: string[] = [];
    for await (const { rows: count, columns, keys } of groups.read(slice, fields)) {
      for (let at = 0; at < count; at++) {
        const key = keys[at] as string;
        const row = deletes.get(key);
        if (row === undefined) {continue;}
        const values = this.storedValues(batch, row, slice.partition);
        const change = { ...merger.row(slots.map((slot) => values[slot])), deleted: true };
        if (merger.apply(columns.map((column) => column[at]), change) === null) {gone.push(key);}
      }
    }
    return gone;
  }

  /**
   * Writes changes to existing groups, and rows that are new. New rows fill up small files first. Tables that merge on read get one
   * such file per partition at most.
   */
  async write(batch: WriteBatch, edits: ReadonlyMap<FileSlice, GroupEdit>, inserts: readonly number[]): Promise<void> {
    const { transaction: { config, settings, snapshot, signal }, compacting, clustering, touched } = this;
    checkNotClustering(edits.keys(), clustering);
    const merges = config.type === 'merge-on-read';
    const queues = new Map<string, RowQueue>();
    const byPartition = new Map<string, number[]>();
    for (const row of inserts) {
      const partition = batch.partitions[row] as string;
      const own = byPartition.get(partition);
      if (own) {own.push(row);} else {byPartition.set(partition, [row]);}
    }
    for (const [partition, rows] of byPartition) {queues.set(partition, new RowQueue(batch, rows));}
    const limit = this.buckets ? 0 : settings.number('hoodie.parquet.small.file.limit', 104_857_600, -Infinity);
    const small = new Map<string, FileSlice[]>();
    if (limit > 0 && queues.size > 0) {
      const known = new Set(await snapshot.partitions(signal));
      const partitions = [...queues.keys()].filter((partition) => known.has(partition));
      const groups = new Map<string, Set<string>>();
      for (const { partition, fileId } of await snapshot.fileGroups(partitions, signal)) {
        const own = groups.get(partition);
        if (own) {own.add(fileId);} else {groups.set(partition, new Set([fileId]));}
      }
      for (const slice of await snapshot.slices({ groups, signal })) {
        const key = groupKey(slice.partition, slice.fileId);
        if (!slice.base || slice.base.size >= limit || touched.has(key) || clustering.has(key) || merges && (compacting.has(key) || slice.logs.some(({ cdc }) => !cdc))) {continue;}
        const own = small.get(slice.partition);
        if (own) {own.push(slice);} else {small.set(slice.partition, [slice]);}
      }
      const names = new Map(Array.from(edits.keys(), (slice) => [groupKey(slice.partition, slice.fileId), slice]));
      const isEdited = (slice: FileSlice): boolean => names.has(groupKey(slice.partition, slice.fileId));
      for (const [partition, slices] of small) {
        slices.sort((left, right) => Number(isEdited(right)) - Number(isEdited(left)) || (left.base?.size ?? 0) - (right.base?.size ?? 0));
        small.set(partition, (merges ? slices.slice(0, 1) : slices).map((slice) => names.get(groupKey(slice.partition, slice.fileId)) ?? slice));
      }
    }
    const isSmall = new Set([...small.values()].flat());
    const none: GroupEdit = { rows: [], removals: new Set() };
    await mapParallel([...edits], parallelFiles, async ([slice, edit]) => {
      const logged = merges && !isSmall.has(slice) ? await this.loggable(slice, batch, edit) : undefined;
      if (logged && (logged.rows.length + logged.removals.size === 0 || await this.logKeys(slice, batch, logged))) {return;}
      this.checkNotCompacting(slice);
      await this.rewriteMerged(slice, batch, edit, isSmall.has(slice) ? queues.get(slice.partition) : undefined);
    });
    await mapParallel([...small], parallelFiles, async ([partition, slices]) => {
      const queue = queues.get(partition) as RowQueue;
      for (const slice of slices) {if (queue.left > 0 && !edits.has(slice)) {await this.rewriteMerged(slice, batch, none, queue);}}
    });
    for (const queue of queues.values()) {await this.fresh.add(batch, queue.take());}
  }

  /** Whether updates can go into log files, whose rows go through the merge rules of the table once more. */
  get canLogUpdates(): boolean {
    const { mode, partial } = this.transaction.config.mergeRules();
    return mode !== 'custom' && partial === undefined;
  }

  /** Whether a change to a row would get lost, because the row has a higher ordering. */
  losesTo(newer: unknown[], older: unknown[]): boolean {
    return this.merger.apply(older, this.merger.row(newer)) === older;
  }

  isDelete(values: unknown[]): boolean {
    return this.merger.marksDeletes && this.merger.row(values).deleted;
  }

  /**
   * Takes rows of the batch out of the groups of other partitions, by the merge rules. Rows that are done get into `placed`. Returns those
   * to add in their new partition.
   */
  async moveRows(batch: WriteBatch, away: ReadonlyMap<FileSlice, readonly number[]>, placed: Set<number>, editOf: (slice: FileSlice) => GroupEdit): Promise<number[]> {
    const { groups, storedMerger } = this;
    const lost = new Set<number>();
    const moved: number[] = [];
    await mapParallel([...away], parallelFiles, async ([slice, rows]) => {
      const wanted = new KeyLookup(new Map(rows.map((row) => [batch.keys[row] as string, row])));
      for await (const { rows: count, columns, keys } of groups.read(slice)) {
        for (let at = 0; at < count; at++) {
          const key = keys[at] as string;
          const row = wanted.get(key);
          if (row === undefined || lost.has(row)) {continue;}
          if (placed.has(row)) {editOf(slice).removals.add(key); continue;}
          const partition = batch.partitions[row] as string;
          const older = columns.map((column) => column[at]);
          const result = storedMerger.apply(older, this.change(batch, row, partition));
          placed.add(row);
          // The row that is there wins, and stays where it is.
          if (result === older) {lost.add(row); continue;}
          editOf(slice).removals.add(key);
          if (result) {moved.push(batch.push(result.slice(groups.metaWidth), key, partition));}
        }
      }
    });
    return moved;
  }

  /** Rejects taking out groups that a pending clustering reads. */
  checkReplaceable(slices: readonly FileSlice[]): void {checkNotClustering(slices, this.clustering);}

  /** A pending compaction makes a base file of its own out of the older one. */
  private checkNotCompacting({ partition, fileId }: FileSlice): void {
    if (this.compacting.has(groupKey(partition, fileId))) {
      throw invalid(`A compaction of the file group ${fileId} is pending. Run it before this change, which rewrites the group`);
    }
  }

  /** Takes rows with a condition out of a group, or changes them. `edit` gets the rows of the merged group. */
  async editGroup(slice: FileSlice, edit: (batch: StoredBatch) => Edits, options?: RewriteOptions): Promise<void> {
    checkNotClustering([slice], this.clustering);
    this.checkNotCompacting(slice);
    await this.rewrite(slice, edit, options);
  }

  /** Finds rows of a batch that others wrote since the write began. */
  clashes(batch: WriteBatch, inserts: readonly number[]): Draft['clashes'] {
    const { transaction: { settings, definitions, signal }, merge, index } = this;
    if (inserts.length === 0 || batch.keys.length === 0) {return undefined;}
    return async (now, changed) => {
      const wanted = { keys: batch.keys, partitions: index.scope === 'table' ? undefined : batch.partitions, rows: inserts };
      const kind = index.kind === 'buckets' ? 'buckets' : 'files';
      return (await new RowFinder(now, settings, definitions, merge, signal).find(wanted, kind, { among: changed })).size > 0;
    };
  }

  /** Every key in some groups, for the record index. */
  async removeKeys(slices: readonly FileSlice[]): Promise<void> {
    if (!this.hasRecordIndex) {return;}
    const { transaction: { snapshot, signal }, merge } = this;
    await mapParallel(slices, parallelFiles, async (slice) => {
      const keys: string[] = [];
      for await (const own of sliceKeys(snapshot, slice, merge, signal)) {for (let at = 0; at < own.length; at++) {keys.push(own[at] as string);}}
      if (keys.length > 0) {this.removed.push({ partition: slice.partition, keys });}
    });
  }

  async draft(more: Pick<Draft, 'replaced' | 'overwrites' | 'clashes' | 'extra'> = {}): Promise<Draft | undefined> {
    await this.fresh.finish();
    const files = [...this.files, ...this.fresh.files];
    if (files.length === 0 && (more.replaced?.size ?? 0) === 0) {return undefined;}
    return { files, added: [...this.added, ...this.fresh.added], removed: this.removed, ...more };
  }
}
