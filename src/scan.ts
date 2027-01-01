import { predicateResult, requireSynchronous } from './callbacks.js';
import { commitMetadata } from './commit-metadata.js';
import { HudiError, invalid } from './errors.js';
import type { FileSlice } from './file-view.js';
import { toInstantTime } from './instant.js';
import type { StoredInstant } from './instant.js';
import type { CustomMerge } from './merge.js';
import { mapParallel } from './parallel.js';
import { Condition } from './predicate.js';
import type { RowFilter } from './predicate.js';
import type { ReadOptions } from './read-options.js';
import { rowBuilder, rowReader } from './row-values.js';
import { wantedKeys } from './row-keys.js';
import type { Row } from './schema-builder.js';
import { fieldOf, isMetaField } from './schema.js';
import type { HudiField } from './schema.js';
import type { Settings } from './settings.js';
import { SliceReader, selectRows } from './slice-reader.js';
import type { Batch, SlicePlan } from './slice-reader.js';
import type { FileIds, Snapshot } from './snapshot.js';
import type { Timeline } from './timeline.js';

/** @internal The rows to read and what to return of them. */
export interface Scan {
  readonly slices: readonly FileSlice[];
  readonly reader: SliceReader;
  /** The columns of the result. The reader returns them first. */
  readonly columns: readonly HudiField[];
  /** A user's filter function on batches of the reader. */
  readonly test: ((batch: Batch) => (row: number) => boolean) | undefined;
  readonly limit: number;
  readonly options: ReadOptions;
}

/** @internal The commits that an incremental read takes. */
export interface CommitRange {
  /** Commits that completed after this time. Undefined takes all. */
  readonly since: string | undefined;
  readonly until: string | undefined;
}

/** @internal */
export function commitRange({ since, until }: Pick<ReadOptions, 'since' | 'until'>, { config }: Timeline): CommitRange {
  if (since === undefined) {throw invalid('until needs since. Use asOf to read the whole table at an earlier time');}
  return {
    since: since === 'earliest' ? undefined : toInstantTime(since, config.zone),
    until: until === undefined ? undefined : toInstantTime(until, config.zone),
  };
}

/** @internal Completed commits within a range, oldest first. Tables before version 8 go by the time a commit began. */
export async function commitsWithin(timeline: Timeline, { since = '', until }: CommitRange): Promise<StoredInstant[]> {
  const byCompletion = timeline.config.version >= 8;
  const timeOf = ({ time, completionTime = time }: StoredInstant): string => byCompletion ? completionTime : time;
  const commits = await timeline.commitsFrom(since, byCompletion ? 'completion' : 'requested');
  return commits.filter((instant) => timeOf(instant) > since && (until === undefined || timeOf(instant) <= until));
}

/** @internal Resolves names of columns, meta columns included. */
export function selectColumns(snapshot: Snapshot, names: readonly string[] | undefined): readonly HudiField[] {
  if (names === undefined) {return snapshot.schema.fields;}
  if (!Array.isArray(names) || new Set(names).size !== names.length) {throw invalid('columns must be a list of different names');}
  return Array.from(names, (name: string) => {
    const field = fieldOf(snapshot.stored, name);
    if (!field) {throw invalid(`The table has no column ${JSON.stringify(name)}`);}
    return field;
  });
}

function parseFilter(where: RowFilter | undefined, snapshot: Snapshot): Condition | ((row: Readonly<Row>) => boolean) | undefined {
  if (where === undefined || typeof where === 'function') {return where;}
  return Condition.parse(where, snapshot.stored.fields);
}

function withColumns(columns: readonly HudiField[], names: Iterable<string>, snapshot: Snapshot): HudiField[] {
  const result = [...columns];
  for (const name of names) {
    const field = fieldOf(snapshot.stored, name);
    if (field && !result.some((column) => column.name === name)) {result.push(field);}
  }
  return result;
}

/**
 * Merges two rows with the same key, for tables with `hoodie.record.merge.mode=CUSTOM`. Undefined stands for a delete, both
 * as an argument and as the result. Hudi supplies the meta columns on the merged row.
 */
export type RowMerge<RowType extends object = Row> = (
  older: Readonly<RowType> | undefined, newer: Readonly<RowType> | undefined,
) => Readonly<RowType> | undefined;

/** @internal */
export function customMerge(merge: RowMerge): (columns: readonly HudiField[]) => CustomMerge {
  return (columns) => {
    const build = rowBuilder(columns, { copy: true });
    const read = rowReader(columns);
    const metaSlots = columns.flatMap(({ name }, slot) => isMetaField(name) ? [slot] : []);
    const toRow = (values: unknown[] | undefined): Row | undefined => values && build(values.map((value) => [value]), 0);
    return (older, newer) => {
      const result = merge(toRow(older), toRow(newer));
      requireSynchronous(result, 'merge');
      if (result === undefined) {return undefined;}
      const values = read(result);
      // A merge can build a fresh row or copy stale metadata. A delete has no newer row to copy from.
      const source = newer ?? older;
      if (source) {for (const slot of metaSlots) {values[slot] = source[slot];}}
      return values;
    };
  };
}

/** @internal */
export function fileIds(stats: Iterable<readonly [partition: string, files: readonly { readonly fileId: string }[]]>): FileIds {
  const ids = new Map<string, Set<string>>();
  for (const [partition, files] of stats) {
    let own = ids.get(partition);
    if (!own) {own = new Set(); ids.set(partition, own);}
    for (const { fileId } of files) {own.add(fileId);}
  }
  return ids;
}

/** @internal */
export interface ReaderOptions extends Pick<SlicePlan, 'within' | 'condition' | 'keys' | 'among' | 'blobContent' | 'signal'> {
  readonly merge: RowMerge | undefined;
}

/** @internal What reading a slice takes from the table. */
export type SliceSource = Pick<Snapshot, 'config' | 'storage' | 'timeline' | 'versions' | 'stored' | 'until'>;

/** @internal Reads columns of a snapshot's slices. */
export function sliceReader(
  { config, storage, timeline, versions, stored, until }: SliceSource, columns: readonly HudiField[], { merge, ...options }: ReaderOptions,
): SliceReader {
  return new SliceReader({
    ...options, storage, timeline, schema: stored, columns, until, rules: config.mergeRules(), custom: merge && customMerge(merge),
    keyFields: config.recordKeyFields, metaFields: config.metaFields, partitionFields: config.partitionFields,
    aligned: versions?.align.bind(versions),
  });
}

/** @internal What a scan is made from. */
export interface ScanSource {
  readonly snapshot: Snapshot;
  readonly settings: Settings;
  readonly merge: RowMerge | undefined;
  /** Asks indexes for the file groups with matching rows. */
  readonly lookup?: ((condition: Condition, keys: readonly string[] | undefined) => Promise<FileIds | undefined>) | undefined;
}

const inBoth = (left: FileIds, right: FileIds): FileIds => new Map(Array.from(left, ([partition, own]) =>
  [partition, new Set([...own].filter((fileId) => right.get(partition)?.has(fileId)))]));

/** @internal */
export async function planScan({ snapshot: latest, settings, merge, lookup }: ScanSource, options: ReadOptions): Promise<Scan> {
  const { columns: names, where, limit = Infinity, mode = 'snapshot', since, until, signal } = options;
  signal?.throwIfAborted();
  if (limit !== Infinity && (!Number.isSafeInteger(limit) || limit < 0)) {throw invalid('limit must be a whole number');}
  if (mode !== 'snapshot' && mode !== 'read-optimized') {throw invalid(`Unknown read mode ${JSON.stringify(mode)}`);}
  const baseOnly = mode === 'read-optimized';
  let snapshot = latest;
  let within: Set<string> | undefined;
  let groups: FileIds | undefined;
  if (since !== undefined || until !== undefined) {
    const { timeline } = latest;
    if (!latest.config.metaFields) {throw new HudiError('INVALID_OPERATION', 'An incremental read needs the meta columns, which the table leaves out');}
    const commits = (await commitsWithin(timeline, commitRange(options, timeline))).filter(({ time }) => time <= latest.until);
    within = new Set(commits.map(({ time }) => time));
    const last = commits.at(-1)?.time;
    if (last !== undefined && last !== latest.instant) {snapshot = latest.rowsBefore(last);}
    groups = fileIds((await mapParallel(commits, 16, (commit) => commitMetadata(timeline, commit, signal))).flatMap(({ stats }) => [...stats]));
  }
  const columns = selectColumns(snapshot, names);
  const filter = parseFilter(where, snapshot);
  const condition = filter instanceof Condition ? filter : undefined;
  const rowTest = typeof filter === 'function' ? filter : undefined;
  const required = withColumns(columns, condition?.columns ?? (rowTest ? snapshot.schema.fields.map(({ name }) => name) : []), snapshot);
  const keys = condition && wantedKeys(condition, snapshot.config, snapshot.stored.fields, settings);
  // A row that the log files deleted is gone from the indexes, and still in the base files.
  const found = condition && lookup && !baseOnly && snapshot === latest ? await lookup(condition, keys) : undefined;
  if (found) {groups = groups ? inBoth(groups, found) : found;}
  const reader = sliceReader(snapshot, required, { merge, condition, keys, signal, within: within && ((instant) => within.has(instant)) });
  const slices = limit === 0 || within?.size === 0 ? [] : await snapshot.slices({ condition, keys, baseOnly, groups, signal });
  const build = rowTest && rowBuilder(required, { copy: true });
  return {
    slices: sortSlices(slices), reader, columns, limit, options,
    test: rowTest && build && ((batch) => (row) => {
      const keep = predicateResult(rowTest(build(batch.columns, row)));
      signal?.throwIfAborted();
      return keep;
    }),
  };
}

function sortSlices(slices: FileSlice[]): FileSlice[] {
  const key = ({ partition, instant, base, logs }: FileSlice): string => `${partition}\n${instant}\n${base?.name ?? logs[0]?.name ?? ''}`;
  return slices.map((slice) => [key(slice), slice] as const).sort(([left], [right]) => left < right ? -1 : 1).map(([, slice]) => slice);
}

const aheadFiles = 16;
const aheadBytes = 64 << 20;
// Merging a log materializes changes by key before the first batch can be yielded.
// Reserve more of the read-ahead budget for those rows than for streamed base files.
const logWeight = 4;

/** Runs generators so that the next ones already work on their first item. Items come in the order of the sources. */
async function* inOrder<Source, Item>(
  sources: readonly Source[], sizeOf: (source: Source) => number, open: (source: Source) => AsyncGenerator<Item, void, undefined>,
  done: () => void,
): AsyncGenerator<Item, void, undefined> {
  const running: { readonly items: AsyncGenerator<Item, void, undefined>; first: Promise<IteratorResult<Item, void>> | undefined; readonly size: number }[] = [];
  let next = 0;
  let bytes = 0;
  try {
    while (next < sources.length || running.length > 0) {
      while (next < sources.length && (running.length === 0 || running.length < aheadFiles && bytes < aheadBytes)) {
        const source = sources[next] as Source;
        const size = sizeOf(source);
        // Always admit the first file so a single oversized slice can make progress.
        if (running.length > 0 && bytes + size > aheadBytes) {break;}
        next++;
        const items = open(source);
        const first = items.next();
        // It is awaited in its turn, which may never come.
        first.catch(() => {});
        running.push({ items, first, size });
        bytes += size;
      }
      const current = running[0] as typeof running[number];
      let result = await current.first;
      current.first = undefined;
      while (result && !result.done) {
        yield result.value;
        result = await current.items.next();
      }
      running.shift();
      bytes -= current.size;
      done();
    }
  } finally {
    await Promise.allSettled(running.map(async ({ items }) => items.return()));
  }
}

const sliceBytes = ({ base, logs }: FileSlice): number => logs.reduce((sum, { size }) => sum + logWeight * size, base?.size ?? 0);

/** @internal The result of a scan, with the columns of the result in front. */
export async function* scanBatches({ slices, reader, test, limit, options: { signal, onProgress } }: Scan): AsyncGenerator<Batch, void, undefined> {
  signal?.throwIfAborted();
  let remaining = limit;
  let filesProcessed = 0;
  let rowsProcessed = 0;
  const report = (): void => {
    onProgress?.({ operation: 'read', phase: 'reading', filesProcessed, filesTotal: slices.length, rowsProcessed });
    signal?.throwIfAborted();
  };
  const batches = inOrder(slices, sliceBytes, (slice) => reader.read(slice), () => {filesProcessed++; report();});
  for await (const batch of batches) {
    signal?.throwIfAborted();
    rowsProcessed += batch.rows;
    const kept = test ? selectRows(batch, test(batch)) : batch;
    if (kept.rows === 0) {continue;}
    if (kept.rows >= remaining) {
      yield { rows: remaining, columns: kept.columns };
      return;
    }
    remaining -= kept.rows;
    yield kept;
  }
  signal?.throwIfAborted();
}

