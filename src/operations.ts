import type { Draft } from './draft.js';
import { HudiError, invalid } from './errors.js';
import type { FileSlice } from './file-view.js';
import { keyGenerator } from './key-generator.js';
import { mapParallel } from './parallel.js';
import type { ColumnVector } from './parquet-read.js';
import { Condition } from './predicate.js';
import type { RowFilter } from './predicate.js';
import type { ProgressCallback } from './progress.js';
import { rowBuilder, rowReader } from './row-values.js';
import { sliceReader } from './scan.js';
import type { RowMerge } from './scan.js';
import type { Row } from './schema-builder.js';
import { fieldOf, sameType } from './schema.js';
import type { HudiField, HudiStruct } from './schema.js';
import { takeSettings } from './settings.js';
import type { HudiSettings, Settings } from './settings.js';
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

/**
 * The key of a row: the value of the key column, or an object with all key columns. An object that has the partition columns
 * too, such as a whole row, is looked for in its partition only.
 */
export type RowKey = string | number | bigint | Date | Uint8Array | object;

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
  for (const [key, value] of Object.entries(metadata)) {
    if (typeof value !== 'string') {throw invalid(`metadata.${key} has to be a text`);}
    if (key === 'schema' || key === 'latest_schema') {throw invalid(`metadata.${key} has a name that Hudi uses itself`);}
  }
  const extra = new Map(Object.entries(metadata));
  const own: WriteContext = { ...context, given: new Map([...context.given, ...takeSettings(options)]), signal };
  return transact(own, startOf, async (transaction) => {
    onProgress?.({ operation: 'write', phase: 'planning', filesProcessed: 0 });
    const draft = await work({ transaction, writer: await TableWriter.for(transaction, context.merge, onProgress) });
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

function needsKey({ recordKeyFields }: TableConfig, what: string): void {
  if (recordKeyFields.length === 0) {throw new HudiError('INVALID_OPERATION', `${what} needs a table with a recordKey`);}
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
  const found = new Set([...(await finder.find(wanted, index.kind === 'records' ? 'records' : 'files', { onlyLive: true })).values()].flat());
  const [first] = found;
  if (fails && first !== undefined) {
    throw new HudiError('INVALID_OPERATION', `The table has rows with the keys of ${found.size} of the new ones already, such as ${JSON.stringify(batch.keys[first])}`);
  }
  const inserts = rows.filter((row) => !found.has(row) && !batch.deleted.has(row));
  if (index.kind === 'buckets') {
    const located = await finder.find({ ...wanted, rows: inserts }, 'buckets');
    return writeLocated(writer, batch, inserts, located);
  }
  await writer.write(batch, new Map(), inserts);
  return writer.draft({ clashes: writer.clashes(batch, inserts) });
}

/** @internal */
export async function upsert<RowType extends object>(context: WriteContext, rows: RowSource<RowType>, options: UpsertOptions<RowType> = {}): Promise<string | undefined> {
  const held = new HeldRows(rows, options.deleteWhen);
  return write(context, options, (config) => {
    needsKey(config, 'upsert');
    return { action: actionOf(config), operation: 'UPSERT' };
  }, async ({ writer }) => upsertRows(writer, held, options.signal));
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
  const placed = new Set<number>();
  const away = new Map<FileSlice, number[]>();
  for (const [slice, own] of located) {
    for (const row of own) {
      const isHome = !index.moves || batch.deleted.has(row) || slice.partition === batch.partitions[row];
      if (isHome) {
        edit(edits, slice).rows.push(row);
        placed.add(row);
        continue;
      }
      const others = away.get(slice);
      if (others) {others.push(row);} else {away.set(slice, [row]);}
    }
  }
  const moved = away.size > 0 ? await writer.moveRows(batch, away, placed, (slice) => edit(edits, slice)) : [];
  const inserts = [...rows.filter((row) => !placed.has(row) && !batch.deleted.has(row)), ...moved];
  await writer.write(batch, edits, inserts);
  return writer.draft({ clashes: writer.clashes(batch, inserts) });
}

/** Keys that were given as values or objects, in the table's own form. */
function readKeys(config: TableConfig, settings: Settings, schema: HudiStruct, keys: Iterable<RowKey>): { keys: string[]; partitions: string[] | undefined } {
  const top = (names: readonly string[]): string[] => [...new Set(names.map((name) => fieldOf(schema, name) ? name : name.split('.')[0] as string))];
  const keyNames = top(config.recordKeyFields);
  const partitionNames = top(config.partitionSpec.map(({ name }) => name));
  const [only] = keyNames;
  const isPlain = (key: unknown): key is Row => isRecord(key) && !(key instanceof Date) && !(key instanceof Uint8Array);
  const list = Array.from(keys, (key): Row => {
    if (isPlain(key)) {return key;}
    if (keyNames.length !== 1 || only === undefined || config.recordKeyFields[0] !== only) {throw invalid(`A key of this table is an object with ${config.recordKeyFields.join(', ')}`);}
    return { [only]: key };
  });
  const hasPartitions = partitionNames.length > 0 && list.every((key) => partitionNames.every((name) => name in key));
  const names = [...new Set([...keyNames, ...hasPartitions || partitionNames.length === 0 ? partitionNames : []])];
  const fields = names.flatMap((name) => fieldOf(schema, name) ?? []);
  const read = rowReader(fields);
  const columns: unknown[][] = schema.fields.map(() => []);
  const slots = fields.map((field) => schema.fields.indexOf(field));
  for (const [row, key] of list.entries()) {
    const values = read(Object.fromEntries(names.map((name) => [name, key[name]])));
    for (const [index, slot] of slots.entries()) {(columns[slot] as unknown[])[row] = values[index];}
  }
  const generator = keyGenerator(config, schema.fields, settings.get);
  const { key } = generator;
  if (!key) {throw new HudiError('INVALID_OPERATION', 'Keys need a table with a recordKey');}
  return {
    keys: list.map((_, row) => key(columns, row)),
    partitions: hasPartitions || partitionNames.length === 0 ? list.map((_, row) => generator.partition(columns, row)) : undefined,
  };
}

/** @internal */
export async function deleteRows(context: WriteContext, options: DeleteOptions): Promise<string | undefined> {
  const { where, keys, signal } = options;
  if ((where === undefined) === (keys === undefined)) {throw invalid('delete takes either where or keys');}
  const list = keys && (typeof keys === 'string' ? undefined : [...keys]);
  if (keys !== undefined && !list) {throw invalid('keys has to be a list');}
  return write(context, options, (config) => {
    if (list) {needsKey(config, 'delete with keys');}
    return { action: actionOf(config), operation: 'DELETE' };
  }, async ({ writer, transaction }) => {
    if (where !== undefined) {return deleteWhere(writer, transaction, where, context.merge, signal);}
    const { settings, snapshot, config } = transaction;
    const { index, finder } = writer;
    const wanted = readKeys(config, settings, snapshot.schema, list as RowKey[]);
    const rows = [...new Map(wanted.keys.map((key, row) => [wanted.partitions && index.scope === 'partition' ? `${wanted.partitions[row] as string}\n${key}` : key, row])).values()];
    const located = await finder.find({ keys: wanted.keys, partitions: index.scope === 'table' ? undefined : wanted.partitions, rows }, index.kind);
    const edits = new Map(Array.from(located, ([slice, own]) => [slice, { rows: [], removals: new Set(own.map((row) => wanted.keys[row] as string)) }]));
    await writer.write(new WriteBatch(writer.fields), edits, []);
    return writer.draft();
  });
}

/** What a filter makes of the columns that files have. */
type Test = (columns: readonly ColumnVector[]) => (row: number) => boolean;

/** Finds slices that may have matching rows, and the test that tells which rows match. */
async function matching(
  { snapshot, signal }: Transaction, where: RowFilter | undefined, fields: readonly HudiField[],
): Promise<{ slices: readonly FileSlice[]; condition: Condition | undefined; test: Test | undefined }> {
  if (where === undefined) {return { slices: await snapshot.slices({ signal }), condition: undefined, test: undefined };}
  if (typeof where !== 'function') {
    const condition = Condition.parse(where, snapshot.stored.fields);
    return { slices: await snapshot.slices({ condition, signal }), condition, test: condition.tester(fields) };
  }
  const build = rowBuilder(snapshot.schema.fields);
  const offset = fields.length - snapshot.schema.fields.length;
  return { slices: await snapshot.slices({ signal }), condition: undefined, test: (columns) => (row) => where(build(columns.slice(offset), row)) };
}

/** Whether a slice has a row for which the filter holds. */
async function hasMatch(snapshot: Snapshot, slice: FileSlice, { condition, test, merge, signal }: {
  readonly condition: Condition | undefined; readonly test: Test | undefined; readonly merge: RowMerge | undefined; readonly signal: AbortSignal | undefined;
}): Promise<boolean> {
  if (!condition || !test) {return true;}
  const fields = condition.columns.flatMap((name) => fieldOf(snapshot.stored, name) ?? []);
  for await (const { rows } of sliceReader(snapshot, fields, { merge, condition, signal }).read(slice)) {if (rows > 0) {return true;}}
  return false;
}

async function deleteWhere(
  writer: TableWriter, transaction: Transaction, where: RowFilter, merge: RowMerge | undefined, signal: AbortSignal | undefined,
): Promise<Draft | undefined> {
  const { snapshot, config } = transaction;
  const { groups } = writer;
  const { slices, condition, test } = await matching(transaction, where, groups.stored);
  const appends = config.type === 'merge-on-read';
  await mapParallel(slices, 4, async (slice) => {
    if (!appends) {
      if (!await hasMatch(snapshot, slice, { condition, test, merge, signal })) {return;}
      await writer.editGroup(slice, ({ rows, columns }) => {
        const matches = (test as Test)(columns);
        const gone = new Map<number, null>();
        for (let row = 0; row < rows; row++) {if (matches(row)) {gone.set(row, null);}}
        return gone;
      });
      return;
    }
    const removals = new Set<string>();
    for await (const { rows, columns, keys } of groups.read(slice)) {
      const matches = (test as Test)(columns);
      for (let row = 0; row < rows; row++) {if (matches(row)) {removals.add(keys[row] as string);}}
    }
    if (removals.size > 0) {await writer.write(new WriteBatch(writer.fields), new Map([[slice, { rows: [], removals }]]), []);}
  });
  return writer.draft();
}

/** Reads what an update gives for a row. */
function changeReader(schema: HudiStruct): (change: unknown) => { readonly slots: readonly number[]; readonly values: readonly unknown[] } {
  const readers = new Map<string, { slots: number[]; read: (row: unknown) => unknown[] }>();
  return (change) => {
    if (!isRecord(change)) {throw invalid('values has to be an object, or a function that returns one');}
    const names = Object.keys(change).filter((name) => change[name] !== undefined);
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

/** @internal */
export async function update(context: WriteContext, { where, values: given, ...options }: UpdateOptions): Promise<string | undefined> {
  const { signal } = options;
  if (typeof given !== 'function' && (!isRecord(given) || Object.keys(given).length === 0)) {throw invalid('update needs values');}
  return write(context, options, (config) => ({ action: actionOf(config), operation: 'UPSERT' }), async ({ writer, transaction }) => {
    const { snapshot, config } = transaction;
    const { groups, fields, generator } = writer;
    const { slices, condition, test } = await matching(transaction, where, groups.stored);
    const read = changeReader(snapshot.schema);
    const fixed = typeof given === 'function' ? undefined : read(given);
    const build = rowBuilder(fields);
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
    /** Appends the changes to the log of a slice, unless a log cannot express them. */
    const logged = async (slice: FileSlice): Promise<boolean> => {
      const changed: { readonly key: string; readonly values: readonly unknown[]; readonly partition: string }[] = [];
      for await (const { rows, columns, keys } of groups.read(slice)) {
        const matches = test?.(columns);
        for (let row = 0; row < rows; row++) {
          if (matches && !matches(row)) {continue;}
          const values = change(columns, row);
          const partition = partitionOf(values);
          if (partition === slice.partition && writer.losesTo(values, columns.slice(groups.metaWidth).map((column) => column[row]))) {return false;}
          changed.push({ key: keys[row] as string, values, partition });
        }
      }
      const own: GroupEdit = { rows: [], removals: new Set() };
      for (const { key, values, partition } of changed) {
        const at = batch.push(values, key, partition);
        if (partition === slice.partition) {own.rows.push(at);} else {own.removals.add(key); moved.push(at);}
      }
      if (changed.length > 0) {await writer.write(batch, new Map([[slice, own]]), []);}
      return true;
    };
    await mapParallel(slices, 4, async (slice) => {
      if (config.type === 'merge-on-read' && writer.canLogUpdates && await logged(slice)) {return;}
      if (!await hasMatch(snapshot, slice, { condition, test, merge: context.merge, signal })) {return;}
      await writer.editGroup(slice, ({ rows, columns, keys }) => {
        const matches = test?.(columns);
        const edits = new Map<number, readonly unknown[] | null>();
        for (let row = 0; row < rows; row++) {
          if (matches && !matches(row)) {continue;}
          const values = change(columns, row);
          const partition = partitionOf(values);
          const isHere = partition === slice.partition;
          if (!isHere) {moved.push(batch.push(values, keys[row] as string, partition));}
          edits.set(row, isHere && !writer.isDelete(values) ? [...columns.slice(0, groups.metaWidth).map((column) => column[row]), ...values] : null);
        }
        return edits;
      });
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
  const wanted = typeof partitions === 'string' ? [partitions] : [...partitions];
  return write(context, options, (config) => {
    if (config.partitionSpec.length === 0) {throw new HudiError('INVALID_OPERATION', 'The table has no partitions');}
    return { action: 'replacecommit', operation: 'DELETE_PARTITION', plan: replacePlan };
  }, async ({ writer, transaction }) => {
    const { snapshot: { schema }, config } = transaction;
    const names = [...new Set(config.partitionSpec.map(({ name }) => fieldOf(schema, name) ? name : name.split('.')[0] as string))];
    const fields = names.flatMap((name) => fieldOf(schema, name) ?? []);
    const read = rowReader(fields);
    const paths = new Set(wanted.map((item) => {
      if (typeof item === 'string') {return item.replace(/^\/+|\/+$/gu, '');}
      if (!isRecord(item) || names.some((name) => !(name in item))) {throw invalid(`A partition is a folder name, or an object with ${names.join(', ')}`);}
      const values = read(item);
      return writer.generator.partition(schema.fields.map((field) => [values[fields.indexOf(field)] ?? null]), 0);
    }));
    const slices = await slicesOf(transaction, paths);
    writer.checkReplaceable(slices);
    await writer.removeKeys(slices);
    return writer.draft({ replaced: groupsOf(slices), overwrites: paths });
  });
}
