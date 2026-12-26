import { compileRecordDecoder } from './avro-binary.js';
import { openBaseFile } from './base-file.js';
import { commitMetadata } from './commit-metadata.js';
import type { WriteStat } from './commit-metadata.js';
import { corrupt, HudiError } from './errors.js';
import { parseDataFile } from './file-names.js';
import type { LogFile } from './file-names.js';
import type { FileSlice } from './file-view.js';
import type { StoredInstant } from './instant.js';
import { blockSchema, decodeAvroRows, readLogBlocks } from './log-format.js';
import { storageSource } from './parquet-read.js';
import type { ReadColumnName, ReadOptions, TimeInput } from './read-options.js';
import { rowBuilder } from './row-values.js';
import { commitRange, commitsWithin, selectColumns, sliceReader } from './scan.js';
import type { RowMerge } from './scan.js';
import type { Row } from './schema-builder.js';
import { COMMIT_TIME_FIELD, fieldOf, RECORD_KEY_FIELD } from './schema.js';
import type { HudiField, HudiStruct } from './schema.js';
import { rowKeys } from './slice-reader.js';
import type { Batch, KeyOf } from './slice-reader.js';
import type { Snapshot } from './snapshot.js';
import { sameValue } from './values.js';

interface ChangeSource {
  /** The commit that made the change. */
  readonly instant: string;
  /** When that commit completed. Pass the last one as `since` to continue from there. */
  readonly completionTime: string;
}

/** What a commit did to one row. */
export type RowChange<RowType extends object = Row> = ChangeSource & (
  | { readonly op: 'insert'; readonly before: null; readonly after: RowType }
  | { readonly op: 'update'; readonly before: RowType; readonly after: RowType }
  | { readonly op: 'delete'; readonly before: RowType; readonly after: null }
);

export interface ChangeOptions<
  RowType extends object = Row, Columns extends readonly ReadColumnName<RowType>[] = readonly ReadColumnName<RowType>[],
> extends Pick<ReadOptions<RowType, Columns>, 'columns' | 'signal' | 'onProgress'> {
  /** Changes of commits after this time. Defaults to `earliest`, the first commit on the timeline. */
  readonly since?: TimeInput | 'earliest';
  /** Changes of commits up to this time. */
  readonly until?: TimeInput;
}

type StoredRow = readonly unknown[];
/** A change with rows of internal values. */
type StoredChange = readonly [before: StoredRow | undefined, after: StoredRow | undefined];

/** The operations that only move rows to other files. */
const services = new Set(['COMPACT', 'LOG_COMPACT', 'CLUSTER', 'INDEX', 'ALTER_SCHEMA']);

/** What a commit did to one file group. */
interface GroupWork {
  readonly partition: string;
  readonly fileId: string;
  readonly replaced: boolean;
  readonly stats: readonly WriteStat[];
}

const justBefore = (instant: string): string => String(BigInt(instant) - 1n).padStart(instant.length, '0');

/** Rows before and after one commit, for the file groups it wrote. */
class CommitChanges {
  private readonly before: Snapshot;
  private readonly after: Snapshot;
  /** The columns to read: those of the result, the key, and the commit time. */
  private readonly columns: readonly HudiField[];
  private readonly keyOf: KeyOf;
  private readonly commitSlot: number;

  constructor(
    private readonly snapshot: Snapshot, private readonly instant: StoredInstant, private readonly selected: readonly HudiField[],
    private readonly merge: RowMerge | undefined, private readonly signal: AbortSignal | undefined,
  ) {
    this.before = snapshot.rowsBefore(justBefore(instant.time));
    this.after = snapshot.rowsBefore(instant.time);
    const { config, stored } = snapshot;
    const columns = [...selected];
    // Without meta columns only the values tell whether a row changed.
    const names = config.metaFields ? [RECORD_KEY_FIELD, COMMIT_TIME_FIELD] : stored.fields.map(({ name }) => name);
    for (const name of names) {
      const field = fieldOf(stored, name);
      if (field && !columns.some((column) => column.name === name)) {columns.push(field);}
    }
    this.columns = columns;
    this.keyOf = rowKeys(columns, config);
    this.commitSlot = columns.findIndex(({ name }) => name === COMMIT_TIME_FIELD);
  }

  private slices(snapshot: Snapshot, { partition, fileId }: GroupWork): Promise<FileSlice[]> {
    return snapshot.slices({ groups: new Map([[partition, new Set([fileId])]]), signal: this.signal });
  }

  /** Whether the group may have less rows than before. */
  async mayDelete(work: GroupWork): Promise<boolean> {
    const { replaced, stats } = work;
    // Rows in log files can turn into deletes when they are merged.
    if (replaced || stats.some(({ numDeletes, path }) => numDeletes > 0 || path.includes('.log.'))) {return true;}
    if (stats.every(({ prevCommit = 'null' }) => prevCommit === 'null')) {return false;}
    // Some writers do not count the rows that they moved to another partition.
    let left = stats.reduce((sum, { numWrites, numInserts }) => sum + numWrites - numInserts, 0);
    for (const { base, logs } of await this.slices(this.before, work)) {
      if (!base || logs.length > 0) {return true;}
      left -= (await openBaseFile(this.snapshot.timeline, base, { signal: this.signal })).rows;
    }
    return left !== 0;
  }

  private async* rows(snapshot: Snapshot, work: GroupWork): AsyncGenerator<Batch, void, undefined> {
    const slices = await this.slices(snapshot, work);
    const reader = sliceReader(snapshot, this.columns, { merge: this.merge, signal: this.signal });
    for (const slice of slices) {yield* reader.read(slice);}
  }

  private rowAt({ columns }: Batch, row: number): StoredRow {
    return this.selected.map((_, slot) => columns[slot]?.[row]);
  }

  /** Rows that the group had before the commit and lacks after it. */
  async* deletes(work: GroupWork): AsyncGenerator<StoredChange, void, undefined> {
    const { keyOf } = this;
    const kept = new Set<string | number>();
    if (!work.replaced) {
      for await (const { rows, columns } of this.rows(this.after, work)) {for (let row = 0; row < rows; row++) {kept.add(keyOf(columns, row));}}
    }
    for await (const batch of this.rows(this.before, work)) {
      for (let row = 0; row < batch.rows; row++) {
        if (!kept.has(keyOf(batch.columns, row))) {yield [this.rowAt(batch, row), undefined];}
      }
    }
  }

  /** Rows that the commit wrote to the group. */
  async* writes(work: GroupWork): AsyncGenerator<StoredChange, void, undefined> {
    const { keyOf, commitSlot, instant: { time } } = this;
    const onlyInserts = work.stats.every(({ path, numInserts, numUpdateWrites, prevCommit }) =>
      !path.includes('.log.') && numUpdateWrites === 0 && (numInserts > 0 || prevCommit === undefined || prevCommit === 'null'));
    const updated = new Map<string | number, { readonly batch: Batch; readonly row: number }[]>();
    for await (const batch of this.rows(this.after, work)) {
      for (let row = 0; row < batch.rows; row++) {
        if (commitSlot >= 0 && batch.columns[commitSlot]?.[row] !== time) {continue;}
        if (onlyInserts && commitSlot >= 0) {yield [undefined, this.rowAt(batch, row)]; continue;}
        const key = keyOf(batch.columns, row);
        const known = updated.get(key);
        if (known) {known.push({ batch, row });} else {updated.set(key, [{ batch, row }]);}
      }
    }
    if (updated.size === 0) {return;}
    for await (const batch of this.rows(this.before, work)) {
      for (let row = 0; row < batch.rows; row++) {
        const key = keyOf(batch.columns, row);
        const found = updated.get(key);
        const newer = found?.shift();
        if (!newer) {continue;}
        if (found?.length === 0) {updated.delete(key);}
        if (commitSlot < 0 && this.columns.every((_, slot) => sameValue(batch.columns[slot]?.[row], newer.batch.columns[slot]?.[newer.row]))) {continue;}
        yield [this.rowAt(batch, row), this.rowAt(newer.batch, newer.row)];
      }
    }
    for (const rows of updated.values()) {for (const { batch, row } of rows) {yield [undefined, this.rowAt(batch, row)];}}
  }

  /** The changes that a commit logged itself. Undefined if it did not log both sides of them. */
  async logged({ partition, stats }: GroupWork): Promise<AsyncGenerator<StoredChange, void, undefined> | undefined> {
    const { snapshot: { storage, versions, schema }, selected, instant: { time }, signal } = this;
    const paths = stats.flatMap(({ cdcStats }) => [...cdcStats ?? []]);
    if (paths.length === 0 || hasMetaColumns(selected) || stats.some(({ cdcStats }) => !cdcStats)) {return undefined;}
    const files = paths.flatMap(([path, size]) => {
      const file = parseDataFile(partition, path.slice(path.lastIndexOf('/') + 1), size);
      return file?.kind === 'log' ? [file] : [];
    });
    const [first] = files;
    if (!first) {return undefined;}
    async function* blocksOf(file: LogFile): ReturnType<typeof readLogBlocks> {
      try {
        for await (const block of readLogBlocks(storageSource(storage, file.path, file.size, signal))) {
          if (block.kind === 'corrupt') {throw corrupt(`Corrupt block in ${file.path} at byte ${block.offset}`);}
          yield block;
        }
      } catch (error) {
        if (!(error instanceof HudiError) || error.code !== 'FILE_NOT_FOUND') {throw error;}
        throw new HudiError('SNAPSHOT_UNAVAILABLE', `A clean removed the changes of commit ${time}. Read them from a later instant on`, { cause: error });
      }
    }
    for await (const block of blocksOf(first)) {
      if (block.kind === 'cdc' && !['before', 'after'].every((name) => fieldOf(blockSchema(block), name))) {return undefined;}
      break;
    }
    return (async function* read() {
      for (const file of files) {
        for await (const block of blocksOf(file)) {
          if (block.kind !== 'cdc') {continue;}
          const stored = blockSchema(block);
          const image = fieldOf(stored, 'after')?.type as HudiStruct;
          const fields = await versions?.align(schema.fields, image, time) ?? schema.fields;
          const type: HudiStruct = { type: 'struct', fields };
          const decode = compileRecordDecoder(stored, [
            { name: 'before', type, nullable: true, default: null }, { name: 'after', type, nullable: true, default: null },
          ]);
          const values = (row: unknown): StoredRow | undefined => row === null || row === undefined ? undefined
            : selected.map(({ name }) => (row as Row)[name]);
          for (const [before, after] of decodeAvroRows(await block.content(), decode)) {yield [values(before), values(after)] as const;}
        }
      }
    })();
  }
}

const hasMetaColumns = (columns: readonly HudiField[]): boolean => columns.some(({ name }) => name.startsWith('_hoodie_'));

/** @internal What commits did to the rows of a table, in the order of the commits and with deletes before other changes. */
export async function* readChanges(
  latest: Snapshot, { columns: names, since = 'earliest', until, signal, onProgress }: ChangeOptions, merge: RowMerge | undefined,
): AsyncGenerator<RowChange, void, undefined> {
  const { timeline } = latest;
  const commits = (await commitsWithin(timeline, commitRange({ since, ...(until !== undefined && { until }) }, timeline)))
    .filter(({ time }) => time <= latest.until);
  const last = commits.at(-1)?.time;
  if (last === undefined) {return;}
  const snapshot = last === latest.instant ? latest : latest.rowsBefore(last);
  const columns = selectColumns(snapshot, names);
  const build = rowBuilder(columns);
  const toRow = (values: StoredRow): Row => build(values.map((value) => [value]), 0);
  let rowsProcessed = 0;
  for (const [index, commit] of commits.entries()) {
    signal?.throwIfAborted();
    onProgress?.({ operation: 'read', phase: 'reading', filesProcessed: index, filesTotal: commits.length, rowsProcessed });
    const { stats, replaced, operation, compacted } = await commitMetadata(timeline, commit, signal);
    if (compacted || services.has(operation.toUpperCase())) {continue;}
    const { time: instant, completionTime = instant } = commit;
    const reader = new CommitChanges(snapshot, commit, columns, merge, signal);
    const emit = ([before, after]: StoredChange): RowChange => {
      rowsProcessed++;
      const source = { instant, completionTime };
      if (!before) {return { ...source, op: 'insert', before: null, after: toRow(after as StoredRow) };}
      return after ? { ...source, op: 'update', before: toRow(before), after: toRow(after) } : { ...source, op: 'delete', before: toRow(before), after: null };
    };
    const work = groupWork(stats, replaced);
    // A row that moves to another partition is a delete in one file group and an insert in another.
    const logs = new Map<GroupWork, true>();
    for (const group of work) {
      const logged = await reader.logged(group);
      if (logged) {logs.set(group, true);}
      if (!logged && !await reader.mayDelete(group)) {continue;}
      for await (const change of logged ?? reader.deletes(group)) {if (!change[1]) {yield emit(change);}}
    }
    for (const group of work) {
      if (group.replaced) {continue;}
      const changes = logs.has(group) ? await reader.logged(group) : reader.writes(group);
      for await (const change of changes ?? []) {if (change[1]) {yield emit(change);}}
    }
  }
}

function groupWork(stats: ReadonlyMap<string, readonly WriteStat[]>, replaced: ReadonlyMap<string, readonly string[]>): GroupWork[] {
  const work: GroupWork[] = [];
  for (const [partition, ids] of replaced) {for (const fileId of ids) {work.push({ partition, fileId, replaced: true, stats: [] });}}
  for (const [partition, own] of stats) {
    for (const fileId of new Set(own.map((stat) => stat.fileId))) {
      work.push({ partition, fileId, replaced: false, stats: own.filter((stat) => stat.fileId === fileId) });
    }
  }
  return work;
}
