import { predicateResult, requireSynchronous } from './callbacks.js';
import { RowQueue } from './data-writer.js';
import type { Probe } from './data-writer.js';
import type { Draft } from './draft.js';
import { HudiError, invalid } from './errors.js';
import { groupKey } from './file-view.js';
import type { FileSlice } from './file-view.js';
import { indexedGroups } from './index-lookup.js';
import type { LookupSource } from './index-lookup.js';
import { mapParallel } from './parallel.js';
import type { ColumnVector } from './parquet-read.js';
import { partitionFolders } from './partition-names.js';
import { Condition } from './predicate.js';
import type { RowFilter } from './predicate.js';
import type { ProgressCallback } from './progress.js';
import { needsKey, readKeys, wantedKeys } from './row-keys.js';
import type { RowKey } from './row-keys.js';
import { rowBuilder, rowReader } from './row-values.js';
import { sliceReader } from './scan.js';
import type { RowMerge } from './scan.js';
import type { Row } from './schema-builder.js';
import { fieldOf, RECORD_KEY_FIELD, sameType } from './schema.js';
import type { HudiField, HudiStruct } from './schema.js';
import { takeSettings } from './settings.js';
import type { HudiSettings } from './settings.js';
import type { Snapshot } from './snapshot.js';
import type { TableConfig } from './table-config.js';
import type { Located } from './tagging.js';
import { isRecord } from './text.js';
import { encodeInstantFile } from './timeline-write.js';
import { transact } from './transaction.js';
import type { Transaction, TransactionStart } from './transaction.js';
import { sameValue } from './values.js';
import { BatchReader, markDeletes, mergeDuplicates, WriteBatch } from './write-batch.js';
import type { RowSource } from './write-batch.js';
import type { WriteContext } from './write-context.js';
import { capture, capturePartitions } from './write-inputs.js';
import { TableWriter } from './write.js';
import type { GroupEdit } from './write.js';

/** Options of every write. Any setting of Hudi goes in by its own name and holds for this write only. */
export interface WriteOptions extends HudiSettings {
  /** Texts to keep with the commit, such as the offsets that a stream has reached. `history()` returns them. */
  readonly metadata?: Readonly<Record<string, string>>;
  readonly signal?: AbortSignal;
  readonly onProgress?: ProgressCallback;
}

export interface AppendOptions extends WriteOptions {
  /**
   * What to do with rows whose key the table has already: `allow`, the default, adds them without a look and is the fastest, `drop`
   * leaves them out, and `fail` throws an error.
   */
  readonly duplicates?: 'allow' | 'drop' | 'fail';
}

export interface UpsertOptions<WriteRow extends object = Row> extends WriteOptions {
  /** Rows for which this is true take the row with their key away. */
  readonly deleteWhen?: (row: Readonly<WriteRow>) => boolean;
}

export type DeleteOptions<RowType extends object = Row> = WriteOptions & (
  { readonly where: RowFilter<RowType>; readonly keys?: undefined } | { readonly keys: Iterable<RowKey>; readonly where?: undefined }
);

export interface UpdateOptions<RowType extends object = Row, WriteRow extends object = RowType> extends WriteOptions {
  /** Defaults to all rows. */
  readonly where?: RowFilter<RowType>;
  /** New values of some columns, or a function that makes them from the row. */
  readonly values: Readonly<Partial<WriteRow>> | ((row: Readonly<RowType>) => Readonly<Partial<WriteRow>>);
}

export interface OverwriteOptions extends WriteOptions {
  /** `all`, the default, replaces the whole table. `written` replaces the partitions that the rows belong to and keeps the others. */
  readonly partitions?: 'all' | 'written';
}

const chunk = 1 << 16;

const actionOf = ({ type }: TableConfig): 'commit' | 'deltacommit' => type === 'merge-on-read' ? 'deltacommit' : 'commit';

/** Whether rows can be gone through a second time. */
function isRepeatable(rows: unknown): boolean {
  if (typeof rows !== 'object' || rows === null || !(Symbol.iterator in rows)) {return false;}
  return (rows as Iterable<unknown>)[Symbol.iterator]() as unknown !== rows;
}

function sameFields(left: readonly HudiField[], right: readonly HudiField[]): boolean {
  return left.length === right.length && left.every(({ name, type, nullable }, index) => {
    const other = right[index] as HudiField;
    return other.name === name && other.nullable === nullable && sameType(type, other.type);
  });
}

interface Work {
  readonly transaction: Transaction;
  readonly writer: TableWriter;
}

/** Runs a write with the options that all have. */
async function write(
  context: WriteContext, options: WriteOptions, startOf: (config: TableConfig) => TransactionStart, work: (given: Work) => Promise<Draft | undefined>, canRepeat?: () => boolean,
): Promise<string | undefined> {
  const { metadata = {}, signal, onProgress } = options;
  const extra = new Map(Object.entries(metadata));
  for (const [key, value] of extra) {
    if (typeof value !== 'string') {throw invalid(`metadata.${key} has to be a text`);}
    if (key === 'schema' || key === 'latest_schema') {throw invalid(`metadata.${key} has a name that Hudi uses itself`);}
  }
  const own: WriteContext = { ...context, given: new Map([...context.given, ...takeSettings(options)]), signal, onProgress };
  return transact(own, startOf, async (transaction) => {
    onProgress?.({ operation: 'write', phase: 'planning', filesProcessed: 0 });
    const draft = await work({ transaction, writer: await TableWriter.for(transaction, context, onProgress) });
    return draft && extra.size > 0 ? { ...draft, extra } : draft;
  }, canRepeat);
}

/** Rows that stay in memory, so that a write can start over with them. */
class HeldRows<RowType extends object> {
  private held: { readonly batch: WriteBatch; readonly rows: readonly number[]; readonly dropped: number } | undefined;
  private isUsed = false;

  constructor(private readonly source: RowSource<RowType>, private readonly isDelete?: ((row: Readonly<RowType>) => boolean)) {}

  async load({ fields, generator, merger, index }: TableWriter, signal: AbortSignal | undefined, unique = true): Promise<{ batch: WriteBatch; rows: readonly number[]; dropped: number }> {
    if (this.held && sameFields(this.held.batch.fields, fields)) {return this.held;}
    if (this.isUsed && !isRepeatable(this.source)) {
      throw new HudiError('COMMIT_CONFLICT', 'The columns of the table were changed during the write, whose rows can be read only once');
    }
    this.isUsed = true;
    const batch = await new BatchReader(this.source, fields, generator, this.isDelete).next(Infinity, signal) ?? new WriteBatch(fields);
    markDeletes(batch, merger);
    const rows = unique ? mergeDuplicates(batch, merger, index.scope) : Array.from({ length: batch.rows }, (_, row) => row);
    this.held = { batch, rows, dropped: batch.rows - rows.length };
    return this.held;
  }
}

const edit = (edits: Map<FileSlice, GroupEdit>, slice: FileSlice): GroupEdit => {
  let own = edits.get(slice);
  if (!own) {own = { rows: [], removals: new Set() }; edits.set(slice, own);}
  return own;
};

/** @internal */
export async function append<RowType extends object>(context: WriteContext, rows: RowSource<RowType>, options: AppendOptions = {}): Promise<string | undefined> {
  const { duplicates = 'allow', signal } = options;
  if (duplicates !== 'allow' && duplicates !== 'drop' && duplicates !== 'fail') {throw invalid(`duplicates is allow, drop or fail, not ${JSON.stringify(duplicates)}`);}
  const held = new HeldRows(rows);
  let isStreaming = false;
  return write(context, options, (config) => ({ action: actionOf(config), operation: 'INSERT' }), async ({ writer, transaction: { config } }) => {
    if (duplicates !== 'allow') {
      needsKey(config, `append with duplicates: ${JSON.stringify(duplicates)}`);
      return insertNew(writer, held, duplicates === 'fail', signal);
    }
    if (writer.index.kind === 'buckets') {return upsertRows(writer, held, signal);}
    isStreaming = true;
    await streamRows(writer, rows, signal);
    return writer.draft();
  }, () => !isStreaming || isRepeatable(rows));
}

/** Writes rows to new files, a part at a time. Returns their partitions. */
async function streamRows<RowType extends object>(writer: TableWriter, rows: RowSource<RowType>, signal: AbortSignal | undefined): Promise<Set<string>> {
  const reader = new BatchReader(rows, writer.fields, writer.generator);
  const partitions = new Set<string>();
  try {
    for (let batch = await reader.next(chunk, signal); batch; batch = await reader.next(chunk, signal)) {
      markDeletes(batch, writer.merger);
      const { deleted } = batch;
      for (const partition of batch.partitions) {partitions.add(partition);}
      await writer.fresh.add(batch, Array.from({ length: batch.rows }, (_, row) => row).filter((row) => !deleted.has(row)));
    }
  } finally {await reader.close();}
  return partitions;
}

/** Adds rows whose keys the table does not have. */
async function insertNew<RowType extends object>(
  writer: TableWriter, held: HeldRows<RowType>, fails: boolean, signal: AbortSignal | undefined,
): Promise<Draft | undefined> {
  const { batch, rows, dropped } = await held.load(writer, signal);
  const { index, finder } = writer;
  if (fails && dropped > 0) {throw new HudiError('INVALID_OPERATION', `${dropped} of the rows have the same key as others of them`);}
  const wanted = { keys: batch.keys, partitions: index.scope === 'table' ? undefined : batch.partitions, rows };
  const matches = await finder.find(wanted, index.kind === 'records' ? 'records' : 'files', { onlyLive: true });
  const found = new Uint8Array(batch.rows);
  let first: number | undefined;
  let count = 0;
  for (const own of matches.values()) {
    for (const row of own) {
      if (found[row]) {continue;}
      found[row] = 1;
      first ??= row;
      count++;
    }
  }
  if (fails && first !== undefined) {
    throw new HudiError('INVALID_OPERATION', `The table has rows with the keys of ${count} of the new ones already, such as ${JSON.stringify(batch.keys[first])}`);
  }
  const inserts = rows.filter((row) => !found[row] && !batch.deleted.has(row));
  if (index.kind === 'buckets') {
    const located = await finder.find({ ...wanted, rows: inserts }, 'buckets');
    return writeLocated(writer, batch, inserts, located);
  }
  await writer.write(batch, new Map(), inserts);
  return writer.draft({ clashes: writer.clashes(batch, inserts) });
}

/** @internal */
export async function upsert<RowType extends object>(context: WriteContext, rows: RowSource<RowType>, options: UpsertOptions<RowType> = {}): Promise<string | undefined> {
  const { deleteWhen, signal } = options;
  if (deleteWhen !== undefined && typeof deleteWhen !== 'function') {throw invalid('deleteWhen must be a function');}
  const held = new HeldRows(rows, deleteWhen);
  return write(context, options, (config) => {
    needsKey(config, 'upsert');
    return { action: actionOf(config), operation: 'UPSERT' };
  }, async ({ writer }) => upsertRows(writer, held, signal));
}

async function upsertRows<RowType extends object>(writer: TableWriter, held: HeldRows<RowType>, signal: AbortSignal | undefined): Promise<Draft | undefined> {
  const { batch, rows } = await held.load(writer, signal);
  const { index, finder } = writer;
  const located = await finder.find({ keys: batch.keys, partitions: index.scope === 'table' ? undefined : batch.partitions, rows }, index.kind);
  return writeLocated(writer, batch, rows, located);
}

/** Changes the rows that were found, and adds the others. */
async function writeLocated(writer: TableWriter, batch: WriteBatch, rows: readonly number[], located: Located): Promise<Draft | undefined> {
  const { index } = writer;
  const edits = new Map<FileSlice, GroupEdit>();
  // Only original batch indices are marked, even when moveRows appends new rows.
  const placed = new Uint8Array(batch.rows);
  const away = new Map<FileSlice, number[]>();
  for (const [slice, own] of located) {
    for (const row of own) {
      const isHome = !index.moves || batch.deleted.has(row) || slice.partition === batch.partitions[row];
      if (isHome) {
        edit(edits, slice).rows.push(row);
        placed[row] = 1;
        continue;
      }
      const others = away.get(slice);
      if (others) {others.push(row);} else {away.set(slice, [row]);}
    }
  }
  const moved = away.size > 0 ? await writer.moveRows(batch, away, placed, (slice) => edit(edits, slice)) : [];
  const inserts = rows.filter((row) => !placed[row] && !batch.deleted.has(row));
  for (const row of moved) {inserts.push(row);}
  await writer.write(batch, edits, inserts);
  return writer.draft({ clashes: writer.clashes(batch, inserts) });
}

/** @internal */
export async function deleteRows(context: WriteContext, options: DeleteOptions): Promise<string | undefined> {
  const { keys, signal } = options;
  const where = capture(options.where);
  if ((where === undefined) === (keys === undefined)) {throw invalid('delete takes either where or keys');}
  if (keys !== undefined && (typeof keys === 'string' || typeof keys?.[Symbol.iterator] !== 'function')) {throw invalid('keys has to be a list');}
  const list = keys && Array.from(keys, capture);
  return write(context, options, (config) => {
    if (list) {needsKey(config, 'delete with keys');}
    return { action: actionOf(config), operation: 'DELETE' };
  }, async ({ writer, transaction }) => {
    if (where !== undefined) {return deleteWhere(context, writer, transaction, where, signal);}
    const { settings, snapshot, config } = transaction;
    const { index, finder } = writer;
    const wanted = readKeys(config, settings, snapshot.schema, list as RowKey[], index.scope);
    const located = await finder.find(wanted, index.kind);
    const edits = new Map<FileSlice, GroupEdit>();
    for (const [slice, own] of located) {
      for (const row of own) {
        const key = wanted.keys[row] as string;
        if (wanted.position(key, slice.partition) !== undefined) {edit(edits, slice).removals.add(key);}
      }
    }
    await writer.write(new WriteBatch(writer.fields), edits, []);
    return writer.draft();
  });
}

/** What a filter makes of the columns that files have. */
type Test = (columns: readonly ColumnVector[]) => (row: number) => boolean;

/** What a filter is about. */
interface Matching {
  /** Slices that may have matching rows. */
  readonly slices: readonly FileSlice[];
  readonly condition?: Condition;
  /** The only record keys that matching rows can have. */
  readonly keys?: readonly string[] | undefined;
  /** Tells which rows match. Undefined if all do. */
  readonly test?: Test;
}

async function matching(
  { merge, uniqueKeys }: WriteContext, { snapshot, settings, definitions, signal }: Transaction, where: RowFilter | undefined, fields: readonly HudiField[],
): Promise<Matching> {
  if (where === undefined) {return { slices: await snapshot.slices({ signal }) };}
  if (typeof where !== 'function') {
    const condition = Condition.parse(where, snapshot.stored.fields);
    const keys = wantedKeys(condition, snapshot.config, snapshot.stored.fields, settings);
    const source: LookupSource = { snapshot, settings, merge, signal, definitions: async () => definitions };
    const groups = uniqueKeys ? await indexedGroups(source, condition, keys) : undefined;
    return { slices: await snapshot.slices({ condition, keys, groups, signal }), condition, keys, test: condition.tester(fields) };
  }
  const build = rowBuilder(snapshot.schema.fields, { copy: true });
  const offset = fields.length - snapshot.schema.fields.length;
  return { slices: await snapshot.slices({ signal }), test: (columns) => (row) => predicateResult(where(build(columns.slice(offset), row))) };
}

/** Finds the row groups where the filter holds for a row, by the columns that it is about. */
function probeOf({ condition }: Matching): Probe | undefined {
  return condition && {
    columns: condition.columns,
    touches: ({ rows, columns }, fields) => {
      const matches = condition.tester(fields)(columns);
      for (let row = 0; row < rows; row++) {if (matches(row)) {return true;}}
      return false;
    },
  };
}

/** Whether a slice has a row for which the filter holds. */
async function hasMatch(snapshot: Snapshot, slice: FileSlice, { condition, keys }: Matching, merge: RowMerge | undefined, signal: AbortSignal | undefined): Promise<boolean> {
  if (!condition) {return true;}
  const fields = condition.columns.flatMap((name) => fieldOf(snapshot.stored, name) ?? []);
  for await (const { rows } of sliceReader(snapshot, fields, { merge, condition, keys, signal }).read(slice)) {if (rows > 0) {return true;}}
  return false;
}

/** A log attempt can stop partway through a slice. Reuse the callback's decisions for that prefix on rewrite.
 * Both passes see the same visible rows in order. Keys can repeat and base file positions can be missing. */
function logFilter({ condition, test }: Matching): { scan: Test | undefined; rewrite: Test | undefined } {
  // The reader already applies declarative filters and may skip entire row groups.
  if (condition || !test) {return { scan: undefined, rewrite: test };}
  const selected: number[] = [];
  let seen = 0, visited = 0, next = 0;
  const scan: Test = (columns) => {
    const matches = test(columns);
    return (row) => {
      const position = seen++;
      if (!matches(row)) {return false;}
      selected.push(position);
      return true;
    };
  };
  const rewrite: Test = (columns) => {
    const matches = test(columns);
    return (row) => {
      const position = visited++;
      if (position >= seen) {return matches(row);}
      if (position !== selected[next]) {return false;}
      next++;
      return true;
    };
  };
  return { scan, rewrite };
}

async function deleteWhere(
  context: WriteContext, writer: TableWriter, transaction: Transaction, where: RowFilter, signal: AbortSignal | undefined,
): Promise<Draft | undefined> {
  const { snapshot, config } = transaction;
  const { groups } = writer;
  const found = await matching(context, transaction, where, groups.stored);
  const { slices, test, condition } = found;
  const probe = probeOf(found);
  const names = condition && new Set([...condition.columns, RECORD_KEY_FIELD, ...config.recordKeyFields.map((name) => name.split('.')[0])]);
  const needed = names ? groups.stored.filter(({ name }) => names.has(name)) : groups.stored;
  const rewritten = async (slice: FileSlice, filter: Test): Promise<void> => writer.editGroup(slice, ({ rows, columns }) => {
    const matches = filter(columns);
    const gone = new Map<number, null>();
    for (let row = 0; row < rows; row++) {if (matches(row)) {gone.set(row, null);}}
    return gone;
  }, { probe });
  const appends = config.type === 'merge-on-read';
  await mapParallel(slices, 4, async (slice) => {
    if (!appends) {
      if (await hasMatch(snapshot, slice, found, context.merge, signal)) {await rewritten(slice, test as Test);}
      return;
    }
    const filter = logFilter(found);
    const removals: string[] = [];
    const places: number[] = [];
    for await (const { rows, columns, keys, placeOf } of groups.read(slice, needed, found)) {
      const matches = filter.scan?.(columns);
      for (let row = 0; row < rows; row++) {
        if (matches && !matches(row)) {continue;}
        removals.push(keys[row] as string);
        if (placeOf) {places.push(placeOf(row));}
      }
    }
    if (removals.length === 0) {return;}
    const changes = { rows: [], removals, places: places.length === removals.length ? { rows: [], removals: places } : undefined };
    if (!await writer.logRows(slice, new WriteBatch(writer.fields), changes)) {await rewritten(slice, filter.rewrite as Test);}
  });
  return writer.draft();
}

/** Reads what an update gives for a row. */
function changeReader(schema: HudiStruct): (change: unknown) => { readonly slots: readonly number[]; readonly values: readonly unknown[] } {
  const readers = new Map<string, { slots: number[]; read: (row: unknown) => unknown[] }>();
  return (change) => {
    requireSynchronous(change, 'values');
    if (!isRecord(change)) {throw invalid('values has to be an object, or a function that returns one');}
    const names = Object.keys(change).filter((name) => change[name] !== undefined);
    if (names.length === 0) {throw invalid('update needs at least one column value');}
    const key = names.join('\n');
    let known = readers.get(key);
    if (!known) {
      const fields = names.map((name) => {
        const field = fieldOf(schema, name);
        if (!field) {throw invalid(`The table has no column ${JSON.stringify(name)}`);}
        return field;
      });
      known = { slots: fields.map((field) => schema.fields.indexOf(field)), read: rowReader(fields) };
      readers.set(key, known);
    }
    return { slots: known.slots, values: known.read(names.length === Object.keys(change).length ? change : Object.fromEntries(names.map((name) => [name, change[name]]))) };
  };
}

interface BucketEdit {
  readonly slice: FileSlice;
  /** Visible row number to a row of the update batch, or null for a removal. */
  readonly changes: Map<number, number | null>;
  readonly incoming: number[];
  readonly places: number[];
  canLog: boolean;
}

/**
 * A bucket has one file group. Plan both sides of a partition move before writing either one,
 * since a bucket can receive rows while others move out in the same update.
 */
async function updateBuckets(
  writer: TableWriter, { slices, test }: Matching, change: (columns: readonly ColumnVector[], row: number) => unknown[],
  partitionOf: (values: readonly unknown[]) => string,
): Promise<Draft | undefined> {
  const { groups, transaction: { config } } = writer;
  const batch = new WriteBatch(writer.fields);
  const moved: number[] = [];
  const plans = new Map<string, BucketEdit>();
  const plan = (slice: FileSlice): BucketEdit => {
    const key = groupKey(slice.partition, slice.fileId);
    let own = plans.get(key);
    if (!own) {
      own = { slice, changes: new Map(), incoming: [], places: [], canLog: config.type === 'merge-on-read' && writer.canLogUpdates };
      plans.set(key, own);
    }
    return own;
  };
  await mapParallel(slices, 4, async (slice) => {
    const own = plan(slice);
    let offset = 0;
    for await (const { rows, columns, keys, placeOf } of groups.read(slice)) {
      const matches = test?.(columns);
      for (let row = 0; row < rows; row++) {
        if (matches && !matches(row)) {continue;}
        const values = change(columns, row);
        const partition = partitionOf(values);
        const deleted = writer.isDelete(values);
        const at = deleted ? null : batch.push(values, keys[row] as string, partition);
        if (at === null || partition !== slice.partition) {
          own.changes.set(offset + row, null);
          if (at !== null) {moved.push(at);}
          own.canLog = false;
        } else {
          own.changes.set(offset + row, at);
          if (placeOf) {own.places.push(placeOf(row));}
          if (own.canLog && writer.losesTo(values, columns.slice(groups.metaWidth).map((column) => column[row]))) {own.canLog = false;}
        }
      }
      offset += rows;
    }
  });
  const located = await writer.finder.find({ keys: batch.keys, partitions: batch.partitions, rows: moved }, 'buckets');
  const fresh = new Set(moved);
  for (const [slice, rows] of located) {
    const { incoming } = plan(slice);
    for (const row of rows) {if (fresh.delete(row)) {incoming.push(row);}}
  }
  await mapParallel([...plans.values()], 4, async ({ slice, changes, incoming, places, canLog }) => {
    if (changes.size === 0 && incoming.length === 0) {return;}
    if (canLog && incoming.length === 0) {
      const rows = [...changes.values()].filter((row) => row !== null);
      if (await writer.logRows(slice, batch, { rows, removals: [], places: places.length === rows.length ? { rows: places, removals: [] } : undefined })) {return;}
    }
    let offset = 0;
    await writer.editGroup(slice, ({ rows, columns }) => {
      const edits = new Map<number, readonly unknown[] | null>();
      for (let row = 0; row < rows; row++) {
        const at = changes.get(offset + row);
        if (at !== undefined) {edits.set(row, at === null ? null : [...columns.slice(0, groups.metaWidth).map((column) => column[row]), ...batch.values(at)]);}
      }
      offset += rows;
      return edits;
    }, { rest: () => new RowQueue(batch, incoming) });
  });
  await writer.fresh.add(batch, fresh);
  return writer.draft({ clashes: writer.clashes(batch, moved) });
}

/** @internal */
export async function update(context: WriteContext, { where: filter, values: input, ...options }: UpdateOptions): Promise<string | undefined> {
  const { signal } = options;
  const given = capture(input);
  const where = capture(filter);
  if (typeof given !== 'function' && (!isRecord(given) || Object.keys(given).length === 0)) {throw invalid('update needs values');}
  return write(context, options, (config) => ({ action: actionOf(config), operation: 'UPSERT' }), async ({ writer, transaction }) => {
    const { snapshot, config } = transaction;
    const { groups, fields, generator } = writer;
    const found = await matching(context, transaction, where, groups.stored);
    const { slices, test } = found;
    const probe = probeOf(found);
    const read = changeReader(snapshot.schema);
    const fixed = typeof given === 'function' ? undefined : read(given);
    const build = rowBuilder(fields, { copy: true });
    const isKey = new Set(config.recordKeyFields.map((name) => fieldOf(snapshot.schema, name) ? name : name.split('.')[0]));
    const batch = new WriteBatch(fields);
    const moved: number[] = [];
    /** The new values of a row, without the meta columns. */
    const change = (columns: readonly ColumnVector[], row: number): unknown[] => {
      const older = columns.slice(groups.metaWidth);
      const { slots, values } = fixed ?? read((given as (row: Row) => unknown)(build(older, row)));
      const result = older.map((column) => column[row]);
      for (const [index, slot] of slots.entries()) {
        if (isKey.has((fields[slot] as HudiField).name) && !sameValue(result[slot], values[index])) {
          throw invalid(`An update cannot change ${(fields[slot] as HudiField).name}, which is part of the key`);
        }
        result[slot] = values[index];
      }
      return result;
    };
    const partitionOf = (values: readonly unknown[]): string => config.partitionSpec.length === 0 ? '' : generator.partition(values.map((value) => [value]), 0);
    if (writer.index.kind === 'buckets' && config.partitionFields.some((name) => !fixed || fixed.slots.some((slot) => {
      const field = fields[slot] as HudiField;
      return name === field.name || name.startsWith(`${field.name}.`);
    }))) {return updateBuckets(writer, found, change, partitionOf);}
    type Update = { readonly key: string; readonly values: unknown[]; readonly partition: string; readonly place: number | undefined };
    /** Return the changes already computed, in match order, if the slice needs a rewrite. */
    const logged = async (slice: FileSlice, scan: Test | undefined): Promise<Update[] | undefined> => {
      const changed: Update[] = [];
      for await (const { rows, columns, keys, placeOf } of groups.read(slice, groups.stored, found)) {
        const matches = scan?.(columns);
        for (let row = 0; row < rows; row++) {
          if (matches && !matches(row)) {continue;}
          const values = change(columns, row);
          const partition = partitionOf(values);
          changed.push({ key: keys[row] as string, values, partition, place: placeOf?.(row) });
          if (partition === slice.partition && writer.losesTo(values, columns.slice(groups.metaWidth).map((column) => column[row]))) {return changed;}
        }
      }
      if (changed.length === 0) {return;}
      const own = { rows: [] as number[], removals: [] as string[] };
      const places = { rows: [] as number[], removals: [] as number[] };
      const away: number[] = [];
      for (const { key, values, partition, place = 0 } of changed) {
        if (writer.isDelete(values)) {
          own.removals.push(key);
          places.removals.push(place);
          continue;
        }
        const isHere = partition === slice.partition;
        const at = batch.push(values, key, partition);
        if (isHere) {own.rows.push(at);} else {own.removals.push(key); away.push(at);}
        (isHere ? places.rows : places.removals).push(place);
      }
      if (!await writer.logRows(slice, batch, { ...own, places: changed.every(({ place }) => place !== undefined) ? places : undefined })) {return changed;}
      moved.push(...away);
    };
    await mapParallel(slices, 4, async (slice) => {
      let rewrite = test;
      let saved: Update[] | undefined;
      if (config.type === 'merge-on-read' && writer.canLogUpdates) {
        const filter = logFilter(found);
        saved = await logged(slice, filter.scan);
        if (!saved) {return;}
        rewrite = filter.rewrite;
      } else if (!await hasMatch(snapshot, slice, found, context.merge, signal)) {return;}
      let next = 0;
      await writer.editGroup(slice, ({ rows, columns, keys }) => {
        const matches = rewrite?.(columns);
        const edits = new Map<number, readonly unknown[] | null>();
        for (let row = 0; row < rows; row++) {
          if (matches && !matches(row)) {continue;}
          const prior = saved?.[next++];
          if (prior && prior.key !== keys[row]) {throw new HudiError('INTERNAL_ERROR', 'Row order changed during an update');}
          const values = prior?.values ?? change(columns, row);
          const partition = prior?.partition ?? partitionOf(values);
          const isHere = partition === slice.partition;
          if (writer.isDelete(values)) {edits.set(row, null); continue;}
          if (!isHere) {moved.push(batch.push(values, keys[row] as string, partition));}
          edits.set(row, isHere ? [...columns.slice(0, groups.metaWidth).map((column) => column[row]), ...values] : null);
        }
        return edits;
      }, { probe });
      if (saved && next < saved.length) {throw new HudiError('INTERNAL_ERROR', 'Rows disappeared during an update');}
    });
    await writer.write(batch, new Map(), moved);
    return writer.draft({ clashes: writer.clashes(batch, moved) });
  });
}

function groupsOf(slices: readonly FileSlice[]): Map<string, string[]> {
  const groups = new Map<string, string[]>();
  for (const { partition, fileId } of slices) {
    const own = groups.get(partition);
    if (own) {own.push(fileId);} else {groups.set(partition, [fileId]);}
  }
  return groups;
}

/** Slices of some partitions, or of all. */
async function slicesOf({ snapshot, signal }: Transaction, partitions?: ReadonlySet<string>): Promise<readonly FileSlice[]> {
  if (!partitions) {return snapshot.slices({ signal });}
  const known = (await snapshot.partitions(signal)).filter((partition) => partitions.has(partition));
  const groups = new Map<string, Set<string>>(known.map((partition) => [partition, new Set()]));
  for (const { partition, fileId } of await snapshot.fileGroups(known, signal)) {groups.get(partition)?.add(fileId);}
  return snapshot.slices({ groups, signal });
}

const replacePlan = encodeInstantFile('requestedReplace', {});

/** @internal */
export async function overwrite<RowType extends object>(context: WriteContext, rows: RowSource<RowType>, options: OverwriteOptions = {}): Promise<string | undefined> {
  const { partitions: scope = 'all', signal } = options;
  if (scope !== 'all' && scope !== 'written') {throw invalid(`partitions is all or written, not ${JSON.stringify(scope)}`);}
  const operation = scope === 'all' ? 'INSERT_OVERWRITE_TABLE' : 'INSERT_OVERWRITE';
  return write(context, options, () => ({ action: 'replacecommit', operation, plan: replacePlan }), async ({ writer, transaction }) => {
    const written = await streamRows(writer, rows, signal);
    const overwrites = scope === 'all' ? 'all' : written;
    const slices = await slicesOf(transaction, scope === 'all' ? undefined : written);
    writer.checkReplaceable(slices);
    await writer.removeKeys(slices);
    return writer.draft({ replaced: groupsOf(slices), overwrites });
  }, () => isRepeatable(rows));
}

/** @internal */
export async function deletePartitions(context: WriteContext, partitions: Iterable<string | object>, options: WriteOptions = {}): Promise<string | undefined> {
  const wanted = capturePartitions(partitions);
  return write(context, options, () => ({ action: 'replacecommit', operation: 'DELETE_PARTITION', plan: replacePlan }), async ({ writer, transaction }) => {
    const paths = partitionFolders(transaction.settings, transaction.snapshot.schema, wanted);
    const slices = await slicesOf(transaction, paths);
    writer.checkReplaceable(slices);
    await writer.removeKeys(slices);
    return writer.draft({ replaced: groupsOf(slices), overwrites: paths });
  });
}
