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
import { COMMIT_SEQNO_FIELD, COMMIT_TIME_FIELD, fieldOf, RECORD_KEY_FIELD } from './schema.js';
import type { HudiField, HudiStruct } from './schema.js';
import { rowKeys } from './slice-reader.js';
import type { Batch, KeyOf } from './slice-reader.js';
import type { Snapshot } from './snapshot.js';
import { sameValue } from './values.js';

interface ChangeSource {
  /** The commit that made the change. */
  readonly instant: string;
  /** When that commit completed. Use `changePage` to resume at an exact commit boundary. */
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

interface KeyChanges {
  before: StoredRow[];
  after: StoredRow[];
}

/** Without meta columns, match unchanged occurrences by their full values before pairing the rest in file order. */
function removeUnchanged(group: KeyChanges): void {
  const { before, after } = group;
  if (before.length === 0 || after.length === 0) {return;}
  // Index by scalar values only. Always check the whole row, including maps, byte arrays and other nested values.
  const bucket = (row: StoredRow): string => JSON.stringify(row.map((value) => typeof value === 'object' ? null : String(value)));
  const candidates = new Map<string, Set<StoredRow>>();
  for (const row of after) {
    const key = bucket(row);
    const rows = candidates.get(key);
    if (rows) {rows.add(row);} else {candidates.set(key, new Set([row]));}
  }
  const kept = new Set<StoredRow>();
  group.before = before.filter((older) => {
    const rows = candidates.get(bucket(older));
    if (!rows) {return true;}
    for (const row of rows) {
      if (!sameValue(older, row)) {continue;}
      rows.delete(row);
      kept.add(row);
      return false;
    }
    return true;
  });
  group.after = after.filter((row) => !kept.has(row));
}

/** Rows before and after one commit, for the file groups it wrote. */
class CommitChanges {
  private readonly before: Snapshot;
  private readonly after: Snapshot;
  /** The selected columns first, then those needed to identify unchanged rows. */
  private readonly columns: readonly HudiField[];
  private readonly keyOf: KeyOf;
  private readonly commitSlot: number;
  private readonly sequenceSlot: number;

  constructor(
    private readonly snapshot: Snapshot, private readonly instant: StoredInstant, private readonly selected: readonly HudiField[],
    private readonly merge: RowMerge | undefined, private readonly signal: AbortSignal | undefined,
  ) {
    this.before = snapshot.rowsBefore(justBefore(instant.time));
    this.after = snapshot.rowsBefore(instant.time);
    const { config, stored } = snapshot;
    const columns = [...selected];
    // Without meta columns only the values tell whether a row changed.
    const names = config.metaFields ? [RECORD_KEY_FIELD, COMMIT_TIME_FIELD, COMMIT_SEQNO_FIELD] : stored.fields.map(({ name }) => name);
    for (const name of names) {
      const field = fieldOf(stored, name);
      if (field && !columns.some((column) => column.name === name)) {columns.push(field);}
    }
    this.columns = columns;
    this.keyOf = rowKeys(columns, config);
    this.commitSlot = columns.findIndex(({ name }) => name === COMMIT_TIME_FIELD);
    this.sequenceSlot = columns.findIndex(({ name }) => name === COMMIT_SEQNO_FIELD);
  }

  private slices(snapshot: Snapshot, { partition, fileId }: GroupWork): Promise<FileSlice[]> {
    return snapshot.slices({ groups: new Map([[partition, new Set([fileId])]]), signal: this.signal });
  }

  /** Whether the group may have less rows than before. */
  private async mayDelete(work: GroupWork): Promise<boolean> {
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

  /** A rewrite changes the file name but preserves the sequence number of each untouched row. */
  private version(key: string | number, { columns }: Batch, row: number): string {
    const sequence = String(columns[this.sequenceSlot]?.[row] ?? columns[this.commitSlot]?.[row]);
    return `${sequence.length}:${sequence}${key}`;
  }

  /** Compare a file group in one pass, or emit deletes and writes separately across multiple groups. */
  private async* compare(work: GroupWork, pass: 'deletes' | 'writes' | 'both'): AsyncGenerator<StoredChange, void, undefined> {
    const deletes = pass !== 'writes';
    const { keyOf, commitSlot, instant: { time } } = this;
    const onlyInserts = !deletes && commitSlot >= 0 && work.stats.every(({ path, numInserts, numUpdateWrites, prevCommit }) =>
      !path.includes('.log.') && numUpdateWrites === 0 && (numInserts > 0 || prevCommit === undefined || prevCommit === 'null'));
    const kept = new Map<string, number>();
    const written = new Map<string | number, KeyChanges>();
    if (!work.replaced) {
      for await (const batch of this.rows(this.after, work)) {
        for (let row = 0; row < batch.rows; row++) {
          const current = commitSlot < 0 || batch.columns[commitSlot]?.[row] === time;
          if (onlyInserts) {
            if (current) {yield [undefined, this.rowAt(batch, row)];}
            continue;
          }
          const key = keyOf(batch.columns, row);
          if (!current) {
            const version = this.version(key, batch, row);
            kept.set(version, (kept.get(version) ?? 0) + 1);
            continue;
          }
          let group = written.get(key);
          if (!group) {group = { before: [], after: [] }; written.set(key, group);}
          group.after.push(batch.columns.map((column) => column[row]));
        }
      }
    }
    if (!deletes && written.size === 0) {return;}
    for await (const batch of this.rows(this.before, work)) {
      for (let row = 0; row < batch.rows; row++) {
        const key = keyOf(batch.columns, row);
        const group = written.get(key);
        if (!deletes && !group) {continue;}
        if (kept.size > 0) {
          const version = this.version(key, batch, row);
          const count = kept.get(version);
          if (count) {
            if (count === 1) {kept.delete(version);} else {kept.set(version, count - 1);}
            continue;
          }
        }
        if (group) {group.before.push(batch.columns.map((column) => column[row]));}
        else {yield [this.rowAt(batch, row), undefined];}
      }
    }
    if (commitSlot < 0) {
      for (const group of written.values()) {
        if (group.before.length !== group.after.length) {removeUnchanged(group);}
      }
    }
    if (deletes) {
      for (const { before, after } of written.values()) {
        for (let row = after.length; row < before.length; row++) {yield [before[row], undefined];}
      }
    }
    if (pass === 'deletes') {return;}
    for (const { before, after } of written.values()) {
      for (const [row, newer] of after.entries()) {
        const older = before[row];
        if (commitSlot < 0 && sameValue(older, newer)) {continue;}
        yield [older, newer];
      }
    }
  }

  async* read(work: readonly GroupWork[]): AsyncGenerator<StoredChange, void, undefined> {
    // A row that moves to another partition is a delete in one file group and an insert in another.
    const logs = new Set<GroupWork>();
    for (const group of work) {
      const logged = await this.logged(group);
      if (logged) {logs.add(group);}
      else if (!await this.mayDelete(group)) {continue;}
      else if (work.length === 1) {
        yield* this.compare(group, 'both');
        return;
      }
      for await (const change of logged ?? this.compare(group, 'deletes')) {if (!change[1]) {yield change;}}
    }
    for (const group of work) {
      if (group.replaced) {continue;}
      const changes = logs.has(group) ? await this.logged(group) : this.compare(group, 'writes');
      for await (const change of changes ?? []) {if (change[1]) {yield change;}}
    }
  }

  /** The changes that a commit logged itself. Undefined if it did not log both sides of them. */
  private async logged({ partition, stats }: GroupWork): Promise<AsyncGenerator<StoredChange, void, undefined> | undefined> {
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
  latest: Snapshot, options: ChangeOptions, merge: RowMerge | undefined,
): AsyncGenerator<RowChange, void, undefined> {
  const { columns: selected, since = 'earliest', until, signal, onProgress } = options;
  signal?.throwIfAborted();
  const names = Array.isArray(selected) ? [...selected] : selected;
  const { timeline } = latest;
  const commits = (await commitsWithin(timeline, commitRange({ since, ...(until !== undefined && { until }) }, timeline)))
    .filter(({ time }) => time <= latest.until);
  yield* readCommitChanges(latest, commits, names, merge, signal, onProgress);
}

/** @internal Read exactly the selected commits, including when completion times coincide. */
export async function* readCommitChanges(
  latest: Snapshot, commits: readonly StoredInstant[], names: readonly string[] | undefined, merge: RowMerge | undefined,
  signal: AbortSignal | undefined, onProgress: ChangeOptions['onProgress'],
): AsyncGenerator<RowChange, void, undefined> {
  const { timeline } = latest;
  signal?.throwIfAborted();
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
    signal?.throwIfAborted();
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
    for await (const change of reader.read(groupWork(stats, replaced))) {
      signal?.throwIfAborted();
      yield emit(change);
      signal?.throwIfAborted();
    }
  }
  signal?.throwIfAborted();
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
