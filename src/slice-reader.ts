import { BinaryReader, compileRecordDecoder } from './avro-binary.js';
import { mightHold, openBaseFile } from './base-file.js';
import type { StoredRows } from './base-file.js';
import { joinSummaries, summarizeColumn } from './column-stats.js';
import { corrupt, UnsupportedHudiFeatureError } from './errors.js';
import type { BaseFile, LogFile } from './file-names.js';
import type { FileSlice } from './file-view.js';
import { readHFileBytes } from './hfile.js';
import { KeyLookup } from './key-lookup.js';
import { blockSchema, decodeAvroRows, decodeDeletes, Header } from './log-format.js';
import type { LogBlock } from './log-format.js';
import { scanLogs } from './log-scan.js';
import { Merger } from './merge.js';
import type { Change, CustomMerge } from './merge.js';
import { columnPath, valueAt } from './ordering.js';
import type { ColumnPath } from './ordering.js';
import { bytesSource, constantVector, ParquetFile } from './parquet-read.js';
import type { ColumnVector, RowGroupInfo } from './parquet-read.js';
import type { ColumnSummary } from './parquet-write.js';
import { partitionValues } from './partition-path.js';
import type { Condition, RangeOf } from './predicate.js';
import { decodePositions } from './roaring-bitmap.js';
import { COMMIT_TIME_FIELD, fieldOf, OPERATION_FIELD, RECORD_KEY_FIELD, storedField } from './schema.js';
import type { HudiField, HudiStruct } from './schema.js';
import type { HudiStorage } from './storage.js';
import type { MergeRules, TableConfig } from './table-config.js';
import type { Timeline } from './timeline.js';
import { defaultValue } from './values.js';
import { editRows, pickRows } from './vectors.js';

/** @internal Rows as one array per column. */
export interface Batch {
  readonly rows: number;
  readonly columns: readonly ColumnVector[];
}

/** Gives the place of a row in the base file. */
type PlaceOf = (row: number) => number;

/** @internal Stands for the place of a row that is in no base file. */
export const noPlace = -2;

/** @internal Rows of a slice. */
export interface PlacedBatch extends Batch {
  /** Where the rows are in the base file. Undefined if the log names rows by their keys only. */
  readonly placeOf?: PlaceOf | undefined;
}

/** Some rows of a batch. */
interface Selected extends Batch {
  /** Where they were in it, unless all of them are here. */
  readonly kept?: ArrayLike<number>;
}

/** The places of the rows that are left. */
const placesOf = (placeOf: PlaceOf | undefined, kept: ArrayLike<number> | undefined): PlaceOf | undefined =>
  placeOf && kept ? (row) => placeOf(kept[row] as number) : placeOf;

/** @internal How to read the slices of a table. */
export interface SlicePlan {
  readonly storage: HudiStorage;
  readonly timeline: Timeline;
  /** All columns of the table, meta columns included. */
  readonly schema: HudiStruct;
  /** The columns to return. */
  readonly columns: readonly HudiField[];
  readonly rules: MergeRules;
  /** Makes the merge function for rows with these columns. */
  readonly custom?: ((columns: readonly HudiField[]) => CustomMerge) | undefined;
  /** Columns that make up the key of a table without meta columns. */
  readonly keyFields: readonly string[];
  readonly metaFields: boolean;
  /** Files may leave these out, because the folder tells their values. */
  readonly partitionFields: readonly string[];
  readonly until: string;
  /** Only rows written by commits for which this is true. */
  readonly within?: ((instant: string) => boolean) | undefined;
  /** Only rows for which it holds. Its columns are among the returned ones. */
  readonly condition?: Condition | undefined;
  /** Only rows with one of these record keys matter. The condition already says so. */
  readonly keys?: readonly string[] | undefined;
  /** Only rows with one of these keys matter, though others can come back too. */
  readonly among?: KeyLookup<unknown> | undefined;
  /** The columns with the names they have in a file that a commit wrote. */
  readonly aligned?: ((columns: readonly HudiField[], stored: HudiStruct, instant: string) => Promise<readonly HudiField[]>) | undefined;
  /** Reads the bytes of blobs that Lance files hold, which rows that move to another file need. */
  readonly blobContent?: boolean | undefined;
  readonly signal?: AbortSignal | undefined;
}

const logOnlyBatch = 1 << 15;
const noValues: ColumnSummary = { min: undefined, max: undefined, values: 0, nulls: 0, bytes: 0, uncompressedBytes: 0 };
/** Only some writers add the column, and the table's schema does not say whether they did. */
const operationField: HudiField = { name: OPERATION_FIELD, type: 'string', nullable: true, default: null };

/** @internal The key of a row, from the values of its key columns. */
export type KeyOf = (columns: readonly ColumnVector[], row: number) => string | number;

function keyReader(names: readonly string[], slots: readonly ColumnPath[]): KeyOf {
  const read = (columns: readonly ColumnVector[], row: number, { slot, path, type }: ColumnPath): unknown =>
    valueAt([(columns[slot] as ColumnVector)[row]], { slot: 0, path, type });
  const [first] = slots;
  if (!first) {throw corrupt('The table has no record key');}
  if (slots.length === 1) {
    const { slot } = first;
    if (first.path.length > 0) {return (columns, row) => String(read(columns, row, first));}
    return (columns, row) => String((columns[slot] as ColumnVector)[row]);
  }
  return (columns, row) => names.map((name, index) => {
    const value = read(columns, row, slots[index] as ColumnPath);
    return `${name}:${value === null || value === undefined ? '__null__' : value === '' ? '__empty__' : String(value)}`;
  }).join(',');
}

/** @internal Reads the keys of rows with these columns, which have to include the key columns. */
export function rowKeys(columns: readonly HudiField[], { metaFields, recordKeyFields }: Pick<TableConfig, 'metaFields' | 'recordKeyFields'>): KeyOf {
  const names = metaFields ? [RECORD_KEY_FIELD] : recordKeyFields;
  return keyReader(names, names.flatMap((name) => columnPath(columns, name) ?? []));
}

function hasPositions({ header }: LogBlock, base: BaseFile | undefined): boolean {
  return base !== undefined && header.get(Header.positionsBaseInstant) === base.instant && Boolean(header.get(Header.recordPositions));
}

/** @internal Reads file slices: the base file, with the changes in the log files applied. */
export class SliceReader {
  /** The columns to return, then those that merging needs as well. */
  private readonly required: readonly HudiField[];
  /** Without columns needed only to locate rows by key. */
  private readonly byPosition: readonly HudiField[];
  private readonly keySlots: readonly ColumnPath[];
  private readonly keyNames: readonly string[];
  private readonly commitSlot: number;
  private readonly matches: ((columns: readonly ColumnVector[]) => (row: number) => boolean) | undefined;
  /** Whether a row's changes cannot make the condition hold, because it only looks at what a key stands for. */
  private readonly testsKeys: boolean;

  constructor(private readonly plan: SlicePlan) {
    const { schema, columns, rules, metaFields, keyFields, within, condition } = plan;
    this.matches = condition?.tester(columns);
    this.testsKeys = condition?.paths.every((path) => path === RECORD_KEY_FIELD || keyFields.includes(path)) ?? false;
    this.keyNames = metaFields ? [RECORD_KEY_FIELD] : keyFields;
    const names = [
      ...Merger.requiredColumns(rules), ...(within ? [COMMIT_TIME_FIELD] : []),
      // A merge function gets whole rows.
      ...(rules.mode === 'custom' ? schema.fields.map(({ name }) => name) : []),
    ];
    const include = (extra: readonly string[]): HudiField[] => {
      const result = [...columns];
      for (const name of extra) {
        const field = fieldOf(schema, name) ?? (name === OPERATION_FIELD ? operationField : fieldOf(schema, name.split('.')[0] as string));
        if (field && !result.some((column) => column.name === field.name)) {result.push(field);}
      }
      return result;
    };
    this.required = include([...this.keyNames, ...names]);
    this.byPosition = within || rules.mode === 'custom' ? this.required : include(names);
    this.keySlots = this.keyNames.flatMap((name) => columnPath(this.required, name) ?? []);
    this.commitSlot = this.required.findIndex(({ name }) => name === COMMIT_TIME_FIELD);
  }

  private get outputWidth(): number {return this.plan.within ? this.required.length : this.plan.columns.length;}

  private async aligned(columns: readonly HudiField[], stored: HudiStruct, instant: string): Promise<readonly HudiField[]> {
    return await this.plan.aligned?.(columns, stored, instant) ?? columns;
  }

  /** Yields the plan's columns, for the rows that match its condition. */
  async* read(slice: FileSlice): AsyncGenerator<PlacedBatch, void, undefined> {
    const { matches, plan } = this;
    const width = plan.columns.length;
    for await (const merged of this.merged(slice)) {
      const { rows, columns, kept } = this.written(merged);
      const batch = { rows, columns: columns.length === width ? columns : columns.slice(0, width) };
      const found: Selected = matches ? selectRows(batch, matches(batch.columns)) : batch;
      if (found.rows > 0) {yield { rows: found.rows, columns: found.columns, placeOf: placesOf(placesOf(merged.placeOf, kept), found.kept) };}
    }
  }

  /**
   * What a file holds in the plan's columns, whatever other files say about its rows. Undefined stands for a column that a log file
   * leaves out, which is every column if it only has deletes.
   */
  async summarize(file: BaseFile | LogFile): Promise<(ColumnSummary | undefined)[]> {
    const { columns } = this.plan;
    const summaries: (ColumnSummary | undefined)[] = file.kind === 'base' ? columns.map(() => noValues) : Array(columns.length).fill(undefined);
    const add = (slot: number, summary: ColumnSummary): void => {
      const known = summaries[slot];
      summaries[slot] = known ? joinSummaries(columns[slot] as HudiField, known, summary) : summary;
    };
    if (file.kind === 'base') {await this.summarizeBase(file, add);} else {await this.summarizeLog(file, add);}
    return summaries;
  }

  private async summarizeBase(base: BaseFile, add: (slot: number, summary: ColumnSummary) => void): Promise<void> {
    const { timeline, signal, columns } = this.plan;
    const file = await openBaseFile(timeline, base, { signal });
    const fields = await this.aligned(columns, file.schema, base.instant);
    const folder = new Map(this.folderColumns(base.partition, fields, file.schema));
    for (const group of file.groups) {
      if (group.rows === 0) {continue;}
      const unknown: number[] = [];
      for (const [slot, field] of fields.entries()) {
        const own = storedField(file.schema, field);
        if (own) {
          const summary = file.summary(group, { ...field, name: own.name });
          if (summary) {add(slot, summary);} else {unknown.push(slot);}
          continue;
        }
        const value = folder.has(slot) ? folder.get(slot) : defaultValue(field.default, field.type);
        add(slot, value === null || value === undefined ? { ...noValues, values: group.rows, nulls: group.rows } : { ...noValues, min: value, max: value, values: group.rows });
      }
      if (unknown.length === 0) {continue;}
      const vectors = await file.readGroup(group, unknown.map((slot) => fields[slot] as HudiField), signal);
      for (const [index, slot] of unknown.entries()) {add(slot, summarizeColumn(columns[slot] as HudiField, vectors[index] as ColumnVector));}
    }
  }

  private async summarizeLog(file: LogFile, add: (slot: number, summary: ColumnSummary) => void): Promise<void> {
    for await (const { columns } of this.stored(file)) {
      for (const [slot, vector] of columns.entries()) {
        if (vector) {add(slot, summarizeColumn(this.plan.columns[slot] as HudiField, vector));}
      }
    }
  }

  /** The rows of a file, whatever other files say about them. A column that some rows leave out is undefined. */
  async* stored(file: BaseFile | LogFile): AsyncGenerator<{ readonly rows: number; readonly columns: readonly (ColumnVector | undefined)[] }, void, undefined> {
    const { storage, timeline, until, signal, columns } = this.plan;
    if (file.kind === 'base') {
      yield* this.readBase(file, columns, 'none');
      return;
    }
    for (const { block, instant } of await scanLogs(storage, [file], { timeline, until, signal })) {
      if (block.kind === 'delete') {continue;}
      const { rows, present } = await this.blockRows(block, await block.content(), instant, file.partition);
      if (rows.length > 0) {yield { rows: rows.length, columns: columns.map((_, slot) => present?.[slot] === false ? undefined : rows.map((row) => row[slot])) };}
    }
  }

  private async* merged(slice: FileSlice): AsyncGenerator<PlacedBatch, void, undefined> {
    const { plan } = this;
    if (slice.logs.length === 0) {
      if (!slice.base) {return;}
      for await (const { start, rows, columns } of this.readBase(slice.base, plan.within ? this.required : plan.columns, 'rows', plan.keys)) {
        yield { rows, columns, placeOf: (row) => start + row };
      }
      return;
    }
    const { changes, merger, positional, complete, partial } = await this.changes(slice);
    if (slice.base) {
      const keyOf = keyReader(this.keyNames, this.keySlots);
      // Changes to some columns lack the key columns until they meet their row in the base file.
      const pruning = changes.size === 0 ? 'rows' : this.testsKeys && !partial ? 'groups' : 'none';
      const keys = partial ? undefined : plan.keys;
      const lookup = positional ? undefined : new KeyLookup(changes as Map<string, Change>);
      const find = (key: string | number): Change | undefined => lookup ? lookup.get(key as string) : changes.get(key);
      for await (const found of this.readBase(slice.base, changes.size > 0 || plan.within ? merger.columns : plan.columns, pruning, keys)) {
        const batch: Selected = complete ? found : this.written(found);
        const placeOf = positional ? placesOf((row) => found.start + row, batch.kept) : undefined;
        if (changes.size === 0) {yield { rows: batch.rows, columns: batch.columns, placeOf }; continue;}
        const { rows, columns, kept } = this.mergeBatch(batch, changes, find, merger, placeOf ? (_, row) => placeOf(row) : keyOf);
        yield { rows, columns, placeOf: placesOf(placeOf, kept) };
      }
    }
    for (const batch of this.leftovers(changes)) {yield { ...batch, placeOf: positional ? () => noPlace : undefined };}
  }

  /** The rows that the plan's commits wrote. */
  private written(batch: Batch): Selected {
    const { within } = this.plan;
    const commits = batch.columns[this.commitSlot];
    return within && commits ? selectRows(batch, (row) => within(String(commits[row]))) : batch;
  }

  /** The wanted columns that a file leaves to its folder, by their position. */
  private folderColumns(partition: string, fields: readonly HudiField[], stored: HudiStruct): [number, unknown][] {
    const { partitionFields, schema } = this.plan;
    const missing = fields.flatMap((field, slot) =>
      partitionFields.includes(field.name) && !storedField(stored, field) ? [[slot, field.name] as const] : []);
    if (missing.length === 0) {return [];}
    const values = partitionValues(partition, partitionFields, schema.fields);
    return missing.map(([slot, name]) => [slot, values.get(name) ?? null]);
  }

  /**
   * With `rows`, no change will be applied to the rows, so those that do not match the condition can stay out. With
   * `groups`, no change can make the condition hold, so row groups without a match can. A file without any of the keys can always.
   */
  private async* readBase(
    base: BaseFile, columns: readonly HudiField[], pruning: 'rows' | 'groups' | 'none', keys?: readonly string[],
  ): AsyncGenerator<Batch & { readonly start: number }, void, undefined> {
    const { timeline, signal, condition, blobContent, among } = this.plan;
    const file = await openBaseFile(timeline, base, { blobContent, signal });
    if (keys && !mightHold(file, keys, keys.length)) {return;}
    const fields = await this.aligned(columns, file.schema, base.instant);
    const folder = new Map(this.folderColumns(base.partition, fields, file.schema));
    const prune = pruning === 'none' ? undefined : condition;
    const early = pruning === 'rows' && condition ? fields.map(({ name }) => condition.columns.includes(name)) : undefined;
    for (const group of file.groups) {
      if (group.rows === 0 || prune?.match(columnRanges(file, group, fields, folder)) === 'none' || among && !hasKeys(file, group, among)) {continue;}
      const read = async (wanted: readonly HudiField[]): Promise<ColumnVector[]> => file.readGroup(group, wanted, signal);
      const vectors = early?.includes(true) && early.includes(false) ? await this.readMatching(group.rows, fields, folder, early, read)
        : placeConstants(await read(fields), folder, group.rows);
      if (!vectors) {continue;}
      yield { start: group.start, rows: group.rows, columns: vectors };
    }
  }

  /** Reads the columns of the condition first, and the others only if a row matches. */
  private async readMatching(
    rows: number, fields: readonly HudiField[], folder: ReadonlyMap<number, unknown>, early: readonly boolean[],
    read: (wanted: readonly HudiField[]) => Promise<ColumnVector[]>,
  ): Promise<ColumnVector[] | undefined> {
    const vectors: ColumnVector[] = Array(fields.length);
    const load = async (wanted: boolean): Promise<void> => {
      const slots = [...early.keys()].filter((slot) => early[slot] === wanted);
      const found = await read(slots.map((slot) => fields[slot] as HudiField));
      for (const [index, slot] of slots.entries()) {vectors[slot] = found[index] as ColumnVector;}
      placeConstants(vectors, new Map([...folder].filter(([slot]) => early[slot] === wanted)), rows);
    };
    await load(true);
    const matches = this.matches?.(vectors);
    if (matches) {
      let row = 0;
      while (row < rows && !matches(row)) {row++;}
      if (row === rows) {return undefined;}
    }
    await load(false);
    return vectors;
  }

  /**
   * Reads the log files of a slice down to one change per key. `complete` says that they need all rows of the base file,
   * those of other commits included.
   */
  private async changes(
    slice: FileSlice,
  ): Promise<{ changes: Map<string | number, Change>; merger: Merger; positional: boolean; complete: boolean; partial: boolean }> {
    const { storage, timeline, until, within, signal, rules, custom } = this.plan;
    const changes = new Map<string | number, Change>();
    const keyOf = keyReader(this.keyNames, this.keySlots);
    // Older rows can win by event time or contribute to a custom merge. Filter their commit times after merging.
    const logRange = rules.mode === 'commit-time' && !rules.partial ? within : undefined;
    let blocks = await scanLogs(storage, slice.logs, { timeline, until, within: logRange, signal });
    // An update of some columns is no row without the older values of the others.
    const partial = blocks.some(({ block }) => rules.partial !== undefined || block.header.get(Header.isPartial) === 'true');
    const complete = !logRange || partial;
    if (logRange && partial) {blocks = await scanLogs(storage, slice.logs, { timeline, until, signal });}
    // Positions name single rows, which matters where the base file has a key more than once.
    const positional = blocks.every(({ block }) => hasPositions(block, slice.base));
    const required = positional ? this.byPosition : this.required;
    const merger = new Merger(rules, required, custom?.(required));
    const width = required.length;
    const cells: unknown[][] = Array.from({ length: width }, () => [null]);
    for (const { block, instant } of blocks) {
      const content = await block.content();
      const positions = positional ? decodePositions(block.header.get(Header.recordPositions) ?? '') : undefined;
      if (block.kind === 'delete') {
        for (const [index, entry] of decodeDeletes(content).entries()) {
          const key = positions?.[index] ?? entry.key;
          changes.set(key, merger.combine(changes.get(key), merger.delete(entry)));
        }
        continue;
      }
      const { rows, present } = await this.blockRows(block, content, instant, slice.partition, required);
      if (positions) {
        for (const [index, row] of rows.entries()) {
          const key = positions[index] as number;
          changes.set(key, merger.combine(changes.get(key), merger.row(row, present)));
        }
        continue;
      }
      const [first] = this.keySlots;
      const single = this.keySlots.length === 1 && first?.path.length === 0 ? first.slot : -1;
      for (const row of rows) {
        let key: string | number;
        if (single >= 0 && typeof row[single] === 'string') {key = row[single];} else {
          for (let column = 0; column < width; column++) {(cells[column] as unknown[])[0] = row[column];}
          key = keyOf(cells, 0);
        }
        changes.set(key, merger.combine(changes.get(key), merger.row(row, present)));
      }
    }
    return { changes, merger, positional, complete, partial };
  }

  private async blockRows(
    block: LogBlock, content: Uint8Array, instant: string, partition: string, required = this.required,
  ): Promise<{ rows: unknown[][]; present?: boolean[] | undefined }> {
    const partial = block.header.get(Header.isPartial) === 'true';
    const presentIn = (stored: HudiStruct, fields: readonly HudiField[]): boolean[] | undefined => partial
      ? fields.map((field) => storedField(stored, field) !== undefined) : undefined;
    const finish = (rows: unknown[][], stored: HudiStruct, fields: readonly HudiField[]) => {
      const folder = this.folderColumns(partition, fields, stored);
      if (folder.length > 0) {for (const row of rows) {for (const [slot, value] of folder) {row[slot] = value;}}}
      return { rows, present: presentIn(stored, fields) };
    };
    if (block.kind === 'avro') {
      const stored = blockSchema(block);
      const fields = await this.aligned(required, stored, instant);
      return finish(decodeAvroRows(content, compileRecordDecoder(stored, fields)), stored, fields);
    }
    if (block.kind === 'parquet') {
      const file = await ParquetFile.open(bytesSource(content));
      const fields = await this.aligned(required, file.schema, instant);
      const rows: unknown[][] = [];
      for (const group of file.groups) {
        const vectors = await file.readGroup(group, fields);
        for (let row = 0; row < group.rows; row++) {rows.push(vectors.map((vector) => vector[row]));}
      }
      return finish(rows, file.schema, fields);
    }
    if (block.kind === 'hfile') {
      const stored = blockSchema(block);
      const fields = await this.aligned(required, stored, instant);
      const decode = compileRecordDecoder(stored, fields);
      // Writers empty a field named `key`, because each entry has its key next to it.
      const slot = fields.findIndex((field) => field.name === 'key');
      const rows: unknown[][] = [];
      for await (const entries of (await readHFileBytes(content)).entryBatches()) {
        for (const { key, value } of entries) {
          const row = decode(new BinaryReader(value));
          if (slot >= 0 && row[slot] === '') {row[slot] = key;}
          rows.push(row);
        }
      }
      return finish(rows, stored, fields);
    }
    throw new UnsupportedHudiFeatureError(`Log blocks in the ${block.kind} format cannot be read`);
  }

  private mergeBatch(batch: Batch, changes: Map<string | number, Change>, find: (key: string | number) => Change | undefined, merger: Merger, keyOf: KeyOf): Selected {
    const { rows, columns } = batch;
    const width = merger.columns.length;
    const wanted = columns.slice(0, this.outputWidth);
    const edits = new Map<number, unknown[] | null>();
    for (let row = 0; row < rows; row++) {
      const key = keyOf(columns, row);
      const change = find(key);
      if (!change) {continue;}
      changes.delete(key);
      const base: unknown[] = Array(width);
      for (let column = 0; column < width; column++) {base[column] = (columns[column] as ColumnVector)[row];}
      const result = merger.apply(base, change);
      if (result !== base) {edits.set(row, result);}
    }
    return editRows(wanted, rows, edits);
  }

  /** Rows whose keys are not in the base file. */
  private* leftovers(changes: ReadonlyMap<string | number, Change>): Generator<Batch, void, undefined> {
    const wanted = this.outputWidth;
    let columns: unknown[][] = Array.from({ length: wanted }, () => []);
    let rows = 0;
    for (const { deleted, values } of changes.values()) {
      if (deleted || !values) {continue;}
      for (let column = 0; column < wanted; column++) {(columns[column] as unknown[]).push(values[column]);}
      if (++rows === logOnlyBatch) {
        yield { rows, columns };
        columns = Array.from({ length: wanted }, () => []);
        rows = 0;
      }
    }
    if (rows > 0) {yield { rows, columns };}
  }
}

function placeConstants(vectors: ColumnVector[], constants: ReadonlyMap<number, unknown>, rows: number): ColumnVector[] {
  for (const [slot, value] of constants) {vectors[slot] = constantVector(value, rows);}
  return vectors;
}

const constantRange = (value: unknown): ReturnType<RangeOf> => value === null || value === undefined
  ? { nulls: true, values: false } : { min: value, max: value, nulls: false, values: true };

/** @internal Whether a row group can have one of the record keys, by what the file says about it. */
export function hasKeys(file: StoredRows, group: RowGroupInfo, keys: KeyLookup<unknown>): boolean {
  const range = file.ranges(group)(RECORD_KEY_FIELD, 'string');
  return !range?.values || keys.overlaps(range.min as string, range.max as string);
}

/** What is known about the columns of a row group, by the names that the table has for them. */
function columnRanges(file: StoredRows, group: RowGroupInfo, fields: readonly HudiField[], folder: ReadonlyMap<number, unknown>): RangeOf {
  const stored = file.ranges(group);
  return (column, type) => {
    const slot = fields.findIndex(({ name }) => name === column);
    const field = fields[slot];
    if (!field) {
      // A renamed struct can have renamed fields too.
      const parent = fields.find(({ name }) => name === column.split('.')[0]);
      return parent?.stored === undefined ? stored(column, type) : undefined;
    }
    if (folder.has(slot)) {return constantRange(folder.get(slot));}
    const own = storedField(file.schema, field);
    return own ? stored(own.name, type) : constantRange(defaultValue(field.default, field.type));
  };
}

/** @internal Keeps the rows for which the test holds. */
export function selectRows({ rows, columns }: Batch, test: (row: number) => boolean): Selected {
  const kept: number[] = [];
  for (let row = 0; row < rows; row++) {if (test(row)) {kept.push(row);}}
  if (kept.length === rows) {return { rows, columns };}
  return { rows: kept.length, columns: columns.map((vector) => pickRows(vector, kept)), kept };
}
