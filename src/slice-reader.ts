import { BinaryReader, compileRecordDecoder } from './avro-binary.js';
import { corrupt, UnsupportedHudiFeatureError } from './errors.js';
import type { BaseFile } from './file-names.js';
import type { FileSlice } from './file-view.js';
import { readHFileBytes } from './hfile.js';
import { blockSchema, decodeAvroRows, decodeDeletes, Header } from './log-format.js';
import type { LogBlock } from './log-format.js';
import { scanLogs } from './log-scan.js';
import { Merger } from './merge.js';
import type { Change, CustomMerge } from './merge.js';
import { columnPath, valueAt } from './ordering.js';
import type { ColumnPath } from './ordering.js';
import { bytesSource, constantVector, ParquetFile, storageSource } from './parquet-read.js';
import type { ColumnVector } from './parquet-read.js';
import { partitionValues } from './partition-path.js';
import { decodePositions } from './roaring-bitmap.js';
import { COMMIT_TIME_FIELD, fieldOf, OPERATION_FIELD, RECORD_KEY_FIELD, storedField } from './schema.js';
import type { HudiField, HudiStruct } from './schema.js';
import type { HudiStorage } from './storage.js';
import type { MergeRules } from './table-config.js';
import type { Timeline } from './timeline.js';

/** @internal Rows as one array per column. */
export interface Batch {
  readonly rows: number;
  readonly columns: readonly ColumnVector[];
}

/** @internal How to read the slices of a table. */
export interface SlicePlan {
  readonly storage: HudiStorage;
  readonly timeline: Timeline;
  /** All columns of the table, meta columns included. */
  readonly schema: HudiStruct;
  /** The columns to return. */
  readonly columns: readonly HudiField[];
  readonly rules: MergeRules;
  readonly custom?: CustomMerge | undefined;
  /** Columns that make up the key of a table without meta columns. */
  readonly keyFields: readonly string[];
  readonly metaFields: boolean;
  /** Files may leave these out, because the folder tells their values. */
  readonly partitionFields: readonly string[];
  readonly until: string;
  /** Only rows written by commits for which this is true. */
  readonly within?: ((instant: string) => boolean) | undefined;
  /** The columns with the names they have in a file that a commit wrote. */
  readonly aligned?: ((columns: readonly HudiField[], stored: HudiStruct, instant: string) => Promise<readonly HudiField[]>) | undefined;
  readonly signal?: AbortSignal | undefined;
}

const logOnlyBatch = 1 << 15;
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

function hasPositions({ header }: LogBlock, base: BaseFile | undefined): boolean {
  return base !== undefined && header.get(Header.positionsBaseInstant) === base.instant && Boolean(header.get(Header.recordPositions));
}

/** @internal Reads file slices: the base file, with the changes in the log files applied. */
export class SliceReader {
  /** The columns to return, then those that merging needs as well. */
  private readonly required: readonly HudiField[];
  private readonly keySlots: readonly ColumnPath[];
  private readonly keyNames: readonly string[];
  private readonly commitSlot: number;

  constructor(private readonly plan: SlicePlan) {
    const { schema, columns, rules, metaFields, keyFields, within } = plan;
    this.keyNames = metaFields ? [RECORD_KEY_FIELD] : keyFields;
    const required = [...columns];
    const names = [
      ...this.keyNames, ...Merger.requiredColumns(rules), ...(within ? [COMMIT_TIME_FIELD] : []),
      // A merge function gets whole rows.
      ...(rules.mode === 'custom' ? schema.fields.map(({ name }) => name) : []),
    ];
    for (const name of names) {
      const field = fieldOf(schema, name) ?? (name === OPERATION_FIELD ? operationField : fieldOf(schema, name.split('.')[0] as string));
      if (field && !required.some((column) => column.name === field.name)) {required.push(field);}
    }
    this.required = required;
    this.keySlots = this.keyNames.flatMap((name) => columnPath(required, name) ?? []);
    this.commitSlot = required.findIndex(({ name }) => name === COMMIT_TIME_FIELD);
  }

  private async aligned(columns: readonly HudiField[], stored: HudiStruct, instant: string): Promise<readonly HudiField[]> {
    return await this.plan.aligned?.(columns, stored, instant) ?? columns;
  }

  async* read(slice: FileSlice): AsyncGenerator<Batch, void, undefined> {
    const { plan } = this;
    if (slice.logs.length === 0) {
      if (slice.base) {yield* this.readBase(slice.base, plan.within ? this.required : plan.columns);}
      return;
    }
    const { changes, merger, positional } = await this.changes(slice);
    if (slice.base) {
      const keyOf = keyReader(this.keyNames, this.keySlots);
      for await (const batch of this.readBase(slice.base, changes.size > 0 || plan.within ? this.required : plan.columns)) {
        yield changes.size === 0 ? { rows: batch.rows, columns: batch.columns.slice(0, plan.columns.length) }
          : this.mergeBatch(batch, changes, merger, positional ? (_, row) => batch.start + row : keyOf);
      }
    }
    yield* this.leftovers(changes);
  }

  private async openBase(base: BaseFile): Promise<ParquetFile> {
    if (base.extension !== 'parquet') {throw new UnsupportedHudiFeatureError(`Base files in the ${base.extension} format cannot be read: ${base.path}`);}
    const { storage, signal } = this.plan;
    return ParquetFile.open(storageSource(storage, base.path, base.size, signal));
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

  private async* readBase(base: BaseFile, columns: readonly HudiField[]): AsyncGenerator<Batch & { readonly start: number }, void, undefined> {
    const { within, signal } = this.plan;
    const file = await this.openBase(base);
    const fields = await this.aligned(columns, file.schema, base.instant);
    const folder = this.folderColumns(base.partition, fields, file.schema);
    for (const group of file.groups) {
      if (group.rows === 0) {continue;}
      const vectors = await file.readGroup(group, fields, signal);
      for (const [slot, value] of folder) {vectors[slot] = constantVector(value, group.rows);}
      const batch = { start: group.start, rows: group.rows, columns: vectors };
      yield within
        ? { start: group.start, ...selectRows(batch, (row) => within(String((vectors[this.commitSlot] as ColumnVector)[row]))) } : batch;
    }
  }

  /** Reads the log files of a slice down to one change per key. */
  private async changes(slice: FileSlice): Promise<{ changes: Map<string | number, Change>; merger: Merger; positional: boolean }> {
    const { storage, timeline, until, within, signal, rules, custom } = this.plan;
    const { required } = this;
    const merger = new Merger(rules, required, custom);
    const changes = new Map<string | number, Change>();
    const keyOf = keyReader(this.keyNames, this.keySlots);
    const width = required.length;
    const cells: unknown[][] = Array.from({ length: width }, () => [null]);
    const blocks = await scanLogs(storage, slice.logs, { timeline, until, within, signal });
    // Positions name single rows, which matters where the base file has a key more than once.
    const positional = !within && blocks.length > 0 && blocks.every(({ block }) => hasPositions(block, slice.base));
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
      const { rows, present } = await this.blockRows(block, content, instant, slice.partition);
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
    return { changes, merger, positional };
  }

  private async blockRows(
    block: LogBlock, content: Uint8Array, instant: string, partition: string,
  ): Promise<{ rows: unknown[][]; present?: boolean[] | undefined }> {
    const { required } = this;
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

  private mergeBatch(batch: Batch, changes: Map<string | number, Change>, merger: Merger, keyOf: KeyOf): Batch {
    const { rows, columns } = batch;
    const width = this.required.length;
    const wanted = this.plan.columns.length;
    const replaced = new Map<number, unknown[] | null>();
    let removed = 0;
    for (let row = 0; row < rows; row++) {
      const key = keyOf(columns, row);
      const change = changes.get(key);
      if (!change) {continue;}
      changes.delete(key);
      const base: unknown[] = Array(width);
      for (let column = 0; column < width; column++) {base[column] = (columns[column] as ColumnVector)[row];}
      const result = merger.apply(base, change);
      if (result === base) {continue;}
      replaced.set(row, result);
      if (result === null) {removed++;}
    }
    if (replaced.size === 0) {return { rows, columns: columns.slice(0, wanted) };}
    const result: unknown[][] = [];
    for (let column = 0; column < wanted; column++) {
      const from = columns[column] as ColumnVector;
      const to: unknown[] = Array(rows - removed);
      let next = 0;
      for (let row = 0; row < rows; row++) {
        const values = replaced.get(row);
        if (values === undefined) {to[next++] = from[row];} else if (values !== null) {to[next++] = values[column];}
      }
      result.push(to);
    }
    return { rows: rows - removed, columns: result };
  }

  /** Rows whose keys are not in the base file. */
  private* leftovers(changes: ReadonlyMap<string | number, Change>): Generator<Batch, void, undefined> {
    const wanted = this.plan.columns.length;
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

/** @internal Keeps the rows for which the test holds. */
export function selectRows({ rows, columns }: Batch, test: (row: number) => boolean): Batch {
  const kept: number[] = [];
  for (let row = 0; row < rows; row++) {if (test(row)) {kept.push(row);}}
  if (kept.length === rows) {return { rows, columns };}
  return { rows: kept.length, columns: columns.map((vector) => kept.map((row) => vector[row])) };
}
