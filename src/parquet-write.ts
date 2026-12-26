import { isDeepStrictEqual } from 'node:util';
import { parquetFormat, parquetWriteByte, parquetWriteCompression, parquetWriteFile, parquetWriteFragments } from 'parquet-typescript/internal';
import type { parquetTypes } from 'parquet-typescript/internal';
import { invalid, UnsupportedHudiFeatureError } from './errors.js';
import { comparator } from './ordering.js';
import type { Compare } from './ordering.js';
import type { ColumnVector, PageRange, ParquetFile, RowGroupInfo, StoredChunk } from './parquet-read.js';
import { blobStruct, decimalWidth, vectorBytes } from './schema.js';
import type { HudiField, HudiStruct, HudiType } from './schema.js';
import { decodeUtf8, encodeUtf8 } from './text.js';
import { decodeUnscaled } from './values.js';
import { joinVectors } from './vectors.js';

type SchemaElement = parquetTypes.SchemaElement;
type Repetition = NonNullable<SchemaElement['repetition_type']>;

function group(name: string, repetition: Repetition, children: readonly SchemaElement[][], more: Partial<SchemaElement> = {}): SchemaElement[] {
  return [{ name, repetition_type: repetition, num_children: children.length, ...more }, ...children.flat()];
}

function primitive(name: string, repetition: Repetition, type: HudiType): SchemaElement {
  const element = { name, repetition_type: repetition };
  const text: Partial<SchemaElement> = { type: 'BYTE_ARRAY', converted_type: 'UTF8', logical_type: { type: 'STRING' } };
  const timestamp = (unit: 'MILLIS' | 'MICROS', isAdjustedToUTC: boolean): SchemaElement => ({
    ...element, type: 'INT64', logical_type: { type: 'TIMESTAMP', unit, isAdjustedToUTC },
    ...(isAdjustedToUTC && { converted_type: `TIMESTAMP_${unit}` }),
  });
  if (typeof type === 'object') {
    switch (type.type) {
      case 'decimal': {
        const { precision, scale, size = decimalWidth(precision) } = type;
        return {
          ...element, type: 'FIXED_LEN_BYTE_ARRAY', type_length: size, converted_type: 'DECIMAL', precision, scale,
          logical_type: { type: 'DECIMAL', precision, scale },
        };
      }
      case 'fixed': return { ...element, type: 'FIXED_LEN_BYTE_ARRAY', type_length: type.size };
      case 'vector': return { ...element, type: 'FIXED_LEN_BYTE_ARRAY', type_length: vectorBytes(type) };
      case 'enum': return { ...element, type: 'BYTE_ARRAY', converted_type: 'ENUM', logical_type: { type: 'ENUM' } };
      default: throw invalid(`Column ${name} is not a primitive`);
    }
  }
  switch (type) {
    case 'boolean': return { ...element, type: 'BOOLEAN' };
    case 'int': return { ...element, type: 'INT32' };
    case 'long': return { ...element, type: 'INT64' };
    case 'float': return { ...element, type: 'FLOAT' };
    case 'double': return { ...element, type: 'DOUBLE' };
    case 'string': case 'uuid': return { ...element, ...text };
    case 'binary': return { ...element, type: 'BYTE_ARRAY' };
    case 'date': return { ...element, type: 'INT32', converted_type: 'DATE', logical_type: { type: 'DATE' } };
    case 'timestamp': return timestamp('MICROS', true);
    case 'timestamp_millis': return timestamp('MILLIS', true);
    case 'timestamp_ntz': return timestamp('MICROS', false);
    case 'timestamp_ntz_millis': return timestamp('MILLIS', false);
    case 'time_millis': return { ...element, type: 'INT32', converted_type: 'TIME_MILLIS', logical_type: { type: 'TIME', unit: 'MILLIS', isAdjustedToUTC: true } };
    case 'time_micros': return { ...element, type: 'INT64', converted_type: 'TIME_MICROS', logical_type: { type: 'TIME', unit: 'MICROS', isAdjustedToUTC: true } };
    default: throw new UnsupportedHudiFeatureError(`Column ${name} has the type ${type}, which Parquet cannot hold`);
  }
}

function elements(name: string, repetition: Repetition, type: HudiType): SchemaElement[] {
  const nested = (field: HudiField): SchemaElement[] => elements(field.name, field.nullable ? 'OPTIONAL' : 'REQUIRED', field.type);
  if (type === 'variant') {
    return group(name, repetition, [
      [{ name: 'metadata', type: 'BYTE_ARRAY', repetition_type: 'REQUIRED' }], [{ name: 'value', type: 'BYTE_ARRAY', repetition_type: 'REQUIRED' }],
    ], { logical_type: { type: 'VARIANT', specification_version: 1 } });
  }
  if (type === 'blob') {return group(name, repetition, blobStruct.fields.map(nested));}
  if (typeof type === 'object') {
    switch (type.type) {
      case 'struct':
        if (type.fields.length === 0) {throw new UnsupportedHudiFeatureError(`Column ${name} is a struct without fields, which Parquet cannot hold`);}
        return group(name, repetition, type.fields.map(nested));
      case 'array': return group(name, repetition, [
        group('list', 'REPEATED', [elements('element', type.elementNullable ? 'OPTIONAL' : 'REQUIRED', type.element)]),
      ], { converted_type: 'LIST', logical_type: { type: 'LIST' } });
      case 'map': return group(name, repetition, [
        group('key_value', 'REPEATED', [
          [primitive('key', 'REQUIRED', 'string')], elements('value', type.valueNullable ? 'OPTIONAL' : 'REQUIRED', type.value),
        ]),
      ], { converted_type: 'MAP', logical_type: { type: 'MAP' } });
      default: break;
    }
  }
  return [primitive(name, repetition, type)];
}

type Write = (value: unknown) => unknown;

/** Maps are lists of entries for the encoder, and symbols are bytes. Every other value goes in as it is. */
function valueWriter(type: HudiType): Write | undefined {
  if (type === 'blob') {return valueWriter(blobStruct);}
  if (typeof type !== 'object') {return undefined;}
  const optional = (item: Write | undefined): Write | undefined => item && ((value) => value === null || value === undefined ? null : item(value));
  switch (type.type) {
    case 'enum': {
      const symbols = new Map(type.symbols.map((symbol) => [symbol, encodeUtf8(symbol)]));
      return (value) => symbols.get(value as string) ?? encodeUtf8(value as string);
    }
    case 'array': {
      const element = optional(valueWriter(type.element));
      return element && ((value) => (value as unknown[]).map(element));
    }
    case 'map': {
      const item = optional(valueWriter(type.value));
      return (value) => Array.from(value as Map<string, unknown>, ([key, entry]) => ({ key, value: item ? item(entry) : entry }));
    }
    case 'struct': {
      const parts = type.fields.map(({ name, type: own }) => ({ name, write: optional(valueWriter(own)) }));
      if (!parts.some(({ write }) => write)) {return undefined;}
      return (value) => {
        const result: Record<string, unknown> = {};
        for (const { name, write } of parts) {
          const item = (value as Record<string, unknown>)[name];
          result[name] = write ? write(item) : item;
        }
        return result;
      };
    }
    default: return undefined;
  }
}

/** @internal What a written file holds in one top-level column. */
export interface ColumnSummary {
  readonly values: number;
  readonly nulls: number;
  /** Bounds in the package's own form, where NaN is the biggest number. Undefined without values. */
  readonly min: unknown;
  readonly max: unknown;
  readonly bytes: number;
  readonly uncompressedBytes: number;
}

/** @internal */
export interface ParquetWriteOptions {
  readonly codec: string;
  readonly level?: string | undefined;
  readonly pageBytes: number;
  readonly dictionary: boolean;
  /** Columns whose values hardly repeat. */
  readonly distinct: ReadonlySet<string>;
  /** Columns to sum up. Undefined for all that can be. */
  readonly summed?: ReadonlySet<string> | undefined;
  /** Rows per row group, which can depend on the first rows. */
  readonly groupRows: number | ((columns: readonly ColumnVector[], rows: number) => number);
}

interface Column {
  readonly field: HudiField;
  readonly schema: SchemaElement[];
  readonly properties: Readonly<Record<string, string>>;
  readonly write: Write | undefined;
  readonly summary: Totals | undefined;
}

/** A column of a copied row group whose bounds are not known yet. */
interface Unsettled {
  readonly file: ParquetFile;
  readonly group: RowGroupInfo;
  readonly field: HudiField;
  readonly summary: Totals;
  /** What the file says, with bounds that are only near the values. */
  readonly known: ColumnSummary | undefined;
}

type Totals = { -readonly [Part in keyof ColumnSummary]: ColumnSummary[Part] };
type Fragment = ReturnType<typeof parquetWriteFragments.encodeColumnFragment>;
type Chunk = Fragment['group']['columns'][number];

const usualGroupRows = 122_880;
/** A row group of this size is worth keeping, however few rows it has. */
const bigGroupBytes = 32 << 20;

const ordered = new Set(['decimal', 'enum', 'fixed']);

/** Bounds of values that the encoder keeps none of, or only the start. */
function exactBounds(values: ColumnVector, compare: Compare): [unknown, unknown] {
  let min: unknown;
  let max: unknown;
  let last: unknown;
  for (let row = 0; row < values.length; row++) {
    const value = values[row];
    if (value === null || value === undefined || value === last) {continue;}
    last = value;
    if (min === undefined || compare(value, min) < 0) {min = value;}
    if (max === undefined || compare(value, max) > 0) {max = value;}
  }
  return [min, max];
}

function boundReader(type: HudiType): (bound: unknown) => unknown {
  if (type === 'string' || type === 'uuid' || (typeof type === 'object' && type.type === 'enum')) {
    return (bound) => bound instanceof Uint8Array ? decodeUtf8(bound) : bound;
  }
  if (typeof type === 'object' && type.type === 'decimal') {return (bound) => bound instanceof Uint8Array ? decodeUnscaled(bound) : bound;}
  return (bound) => bound instanceof Uint8Array ? bound.slice() : bound;
}

const footerKeep = 1 << 16;

/** @internal Writes one Parquet file, row group by row group. */
export class ParquetFileWriter {
  private readonly output = new parquetWriteByte.ByteWriter(footerKeep);
  private readonly metadata: { key: string; value: string }[] = [];
  private readonly file: InstanceType<typeof parquetWriteFile.ParquetWriter>;
  private readonly columns: readonly Column[];
  /** Rows that wait for their row group, as the parts that they came in. */
  private waiting: (readonly ColumnVector[])[] = [];
  private waitingRows = 0;
  private groupRows: number | undefined;
  private written = 0;
  private readonly codec: string;
  private readonly unsettled: Unsettled[] = [];

  constructor(readonly schema: HudiStruct, private readonly options: ParquetWriteOptions) {
    const { codec, level, pageBytes, dictionary, distinct, summed } = options;
    this.codec = codec.toUpperCase();
    const common = {
      'write.parquet.compression-codec': codec, ...(level !== undefined && { 'write.parquet.compression-level': level }),
      'write.parquet.page-size-bytes': String(pageBytes), 'write.parquet.page-version': 'v1',
    };
    this.columns = schema.fields.map((field) => {
      const { name, type, nullable } = field;
      const simple = type !== 'variant' && type !== 'blob' && (typeof type !== 'object' || ordered.has(type.type));
      return {
        field, schema: group('root', 'REQUIRED', [elements(name, nullable ? 'OPTIONAL' : 'REQUIRED', type)]),
        properties: !dictionary || distinct.has(name) ? { ...common, [`write.parquet.dict-encoding-enabled.column.${name}`]: 'false' } : common,
        write: valueWriter(type),
        summary: simple && summed?.has(name) !== false ? { values: 0, nulls: 0, min: undefined, max: undefined, bytes: 0, uncompressedBytes: 0 } : undefined,
      };
    });
    const [root, ...rest] = group(schema.name?.split('.').at(-1) ?? 'hoodie_record', 'REQUIRED', this.columns.map((column) => column.schema.slice(1)));
    const { repetition_type: _, ...message } = root as SchemaElement;
    this.file = new parquetWriteFile.ParquetWriter({
      writer: this.output, schema: [message, ...rest], ...parquetWriteCompression.parquetWriteCompression(common, false).file,
      kvMetadata: this.metadata, createdBy: 'hudi-typescript', version: 1,
    });
  }

  /** Rows given so far. */
  get rows(): number {return this.written + this.waitingRows;}

  /** Bytes of the row groups so far. */
  get size(): number {return this.output.position;}

  /** Rows in the row groups so far. */
  get flushedRows(): number {return this.written;}

  /** Adds rows, given by column. The columns must not change afterwards. */
  append(columns: readonly ColumnVector[], rows: number): void {
    if (rows === 0) {return;}
    const { groupRows: limit } = this.options;
    const groupRows = this.groupRows ??= typeof limit === 'number' ? limit : limit(columns, rows);
    let start = 0;
    while (start < rows) {
      const end = Math.min(rows, start + groupRows - this.waitingRows);
      this.waiting.push(columns.map((values) => slice(values, start, end)));
      this.waitingRows += end - start;
      start = end;
      if (this.waitingRows === groupRows) {this.flush();}
    }
  }

  /** Whether columns of the file are stored in the way in which this writer does it. */
  matches(file: ParquetFile): boolean {
    return this.columns.every(({ field, schema }) => {
      const [stored, own] = [file.elements(field.name), schema.slice(1)];
      return stored.length === own.length && own.every((element, index) => isSameElement(element, stored[index] as SchemaElement));
    });
  }

  /**
   * Takes over a row group of a file that matches, without a change to its pages. `changed` has the columns that do get other values.
   * Returns false if the row group cannot stay as it is, or if it is so small that it should become part of a bigger one.
   */
  async copy(
    file: ParquetFile, group: RowGroupInfo, changed: ReadonlyMap<string, ColumnVector>, signal?: AbortSignal, retained?: readonly PageRange[],
  ): Promise<boolean> {
    const { groupRows = usualGroupRows, waitingRows } = this;
    if (waitingRows > 0 && waitingRows < groupRows / 2 || group.rows < groupRows / 2 && file.bytesOf(group) < bigGroupBytes) {return false;}
    const kept = this.columns.filter(({ field }) => !changed.has(field.name));
    if (kept.length === 0) {return false;}
    const stored = await file.storedColumns(group, new Set(kept.map(({ field }) => field.name)), signal, retained);
    if (!stored || [...stored.values()].some((chunks) => chunks.some(({ metadata }) => metadata.codec !== this.codec))) {return false;}
    this.flush();
    const fragments = this.columns.map((column) => {
      const { field, summary } = column;
      const values = changed.get(field.name);
      if (values) {return encode(column, values, group.rows);}
      const chunks = stored.get(field.name) ?? [];
      if (summary) {
        const known = file.summary(group, field);
        const statistics = chunks[0]?.metadata.statistics;
        if (known && statistics?.is_min_value_exact !== false && statistics?.is_max_value_exact !== false) {addSummary(summary, field.type, known);}
        else {this.unsettled.push({ file, group, field, summary, known });}
      }
      return storedFragment(chunks, group.rows);
    });
    this.addGroup(fragments, group.rows);
    return true;
  }

  /**
   * Finds the bounds of columns for which the files of copied row groups only have the start of them, or none. This reads the few row groups
   * that can hold the lowest or the highest value.
   */
  async settle(signal?: AbortSignal): Promise<void> {
    this.flush();
    for (const { field: { type }, summary } of this.columns) {
      const groups = this.unsettled.filter((one) => one.summary === summary);
      if (!summary || groups.length === 0) {continue;}
      const compare = comparator(type);
      const read = new Set<Unsettled>();
      const load = async (one: Unsettled): Promise<void> => {
        if (read.has(one)) {return;}
        read.add(one);
        const [values] = await one.file.readGroup(one.group, [one.field], signal);
        const [min, max] = exactBounds(values as ColumnVector, compare);
        addBounds(summary, type, min, max);
        if (!one.known) {addCounts(summary, { values: one.group.rows, nulls: countNulls(values as ColumnVector), ...one.file.sizes(one.group, one.field.name) });}
      };
      for (const one of groups) {if (one.known) {addCounts(summary, one.known);} else {await load(one);}}
      const cut = groups.filter(({ known }) => known && known.nulls < known.values) as (Unsettled & { known: ColumnSummary })[];
      for (const one of cut.toSorted((left, right) => compare(left.known.min, right.known.min))) {
        if (summary.min !== undefined && compare(one.known.min, summary.min) > 0) {break;}
        await load(one);
      }
      for (const one of cut.toSorted((left, right) => compare(right.known.max, left.known.max))) {
        if (summary.max !== undefined && compare(one.known.max, summary.max) < 0) {break;}
        await load(one);
      }
    }
    this.unsettled.length = 0;
  }

  private flush(): void {
    const { waiting, waitingRows } = this;
    this.waiting = [];
    this.waitingRows = 0;
    if (waitingRows > 0) {this.writeGroup(this.columns.map((_, index) => joinVectors(waiting.map((part) => part[index] as ColumnVector), waitingRows)), waitingRows);}
  }

  private writeGroup(vectors: readonly ColumnVector[], rows: number): void {
    this.addGroup(this.columns.map((column, index) => encode(column, vectors[index] as ColumnVector, rows)), rows);
  }

  private addGroup(fragments: readonly Fragment[], rows: number): void {
    if (parquetWriteFragments.appendColumnFragments(this.file, fragments, rows, 1n << 62n, true) === undefined) {
      throw invalid('The rows do not fit into one row group');
    }
    this.written += rows;
  }

  finish(metadata: Iterable<readonly [string, string]>): { bytes: Uint8Array; rows: number; columns: ReadonlyMap<string, ColumnSummary> } {
    this.flush();
    for (const [key, value] of metadata) {this.metadata.push({ key, value });}
    this.file.finish();
    const columns = new Map<string, ColumnSummary>();
    for (const { field, summary } of this.columns) {
      if (summary) {columns.set(field.name, summary);}
    }
    const bytes = this.output.getBytes();
    if (this.written === 0) {typeEmptyRowGroups(bytes);}
    return { bytes, rows: this.written, columns };
  }
}

function encode({ field, schema, properties, write, summary }: Column, values: ColumnVector, rows: number): Fragment {
  const data = write ? Array.from(values, (value) => value === null || value === undefined ? null : write(value)) : values;
  const fragment = parquetWriteFragments.encodeColumnFragment({
    schema, columns: [{ name: field.name, data: data as unknown[] }], count: rows, properties,
  });
  for (const chunk of fragment.group.columns) {dropUnsafeBounds(chunk);}
  if (summary) {summarize(summary, field.type, fragment.group.columns[0] as Chunk, values, rows);}
  return fragment;
}

/** Pages of another file. Its page indexes and filters are at other places there, so they stay behind. */
function storedFragment(chunks: readonly StoredChunk[], rows: number): Fragment {
  const bytes = new Uint8Array(chunks.reduce((sum, { bytes: own }) => sum + own.length, 0));
  let at = 0;
  const columns = chunks.map(({ bytes: own, start, metadata }): Chunk => {
    bytes.set(own, at);
    // Offsets count from the start of a file, where four bytes come before the first page.
    const move = BigInt(at + 4 - start);
    at += own.length;
    const { bloom_filter_offset: _offset, bloom_filter_length: _length, index_page_offset: _index, dictionary_page_offset: dictionary, ...rest } = metadata;
    return {
      file_offset: BigInt(start) + move,
      meta_data: { ...rest, data_page_offset: metadata.data_page_offset + move, ...(dictionary !== undefined && dictionary > 0n && { dictionary_page_offset: dictionary + move }) } as Chunk['meta_data'],
    };
  });
  return {
    bytes, indexes: [],
    group: { columns, num_rows: BigInt(rows), total_byte_size: chunks.reduce((sum, { metadata }) => sum + metadata.total_uncompressed_size, 0n), total_compressed_size: BigInt(at) },
  };
}

const elementParts = ['name', 'type', 'type_length', 'num_children', 'converted_type', 'scale', 'precision'] as const;

function isSameElement(left: SchemaElement, right: SchemaElement): boolean {
  return elementParts.every((part) => left[part] === right[part]) && (left.repetition_type ?? 'REQUIRED') === (right.repetition_type ?? 'REQUIRED')
    && isDeepStrictEqual({ ...left.logical_type }, { ...right.logical_type });
}

/** Declares the empty list of row groups in a footer as a list of structs. The Parquet library of Rust refuses files that say anything else there. */
function typeEmptyRowGroups(bytes: Uint8Array): void {
  // No rows, as the field `num_rows`, then the field `row_groups` with an empty list of bytes.
  const at = bytes.findIndex((byte, i) => byte === 0x16 && bytes[i + 1] === 0 && bytes[i + 2] === 0x19 && bytes[i + 3] === 0x03);
  if (at >= 0) {bytes[at + 3] = 0x0c;}
}

function slice(values: ColumnVector, start: number, end: number): ColumnVector {
  if (start === 0 && end === values.length) {return values;}
  if (ArrayBuffer.isView(values)) {return (values as Int32Array).subarray(start, end);}
  return Array.prototype.slice.call(values, start, end) as unknown[];
}

/** Bounds say nothing about values that are not a number, so readers must not skip by them. */
function dropUnsafeBounds({ meta_data: { statistics } }: Chunk): void {
  if (!statistics?.nan_count) {return;}
  delete statistics.min_value;
  delete statistics.max_value;
  delete statistics.is_min_value_exact;
  delete statistics.is_max_value_exact;
}

function addCounts(summary: Totals, { values, nulls, bytes, uncompressedBytes }: Omit<ColumnSummary, 'min' | 'max'>): void {
  summary.values += values;
  summary.nulls += nulls;
  summary.bytes += bytes;
  summary.uncompressedBytes += uncompressedBytes;
}

function addBounds(summary: Totals, type: HudiType, min: unknown, max: unknown): void {
  if (min === undefined || max === undefined) {return;}
  const compare = comparator(type);
  if (summary.min === undefined || compare(min, summary.min) < 0) {summary.min = min;}
  if (summary.max === undefined || compare(max, summary.max) > 0) {summary.max = max;}
}

function addSummary(summary: Totals, type: HudiType, own: ColumnSummary): void {
  addCounts(summary, own);
  addBounds(summary, type, own.min, own.max);
}

function countNulls(values: ColumnVector): number {
  let nulls = 0;
  for (let row = 0; row < values.length; row++) {if (values[row] === null || values[row] === undefined) {nulls++;}}
  return nulls;
}

function summarize(summary: Totals, type: HudiType, { meta_data: { statistics, ...meta } }: Chunk, values: ColumnVector, rows: number): void {
  const nulls = Number(statistics?.null_count ?? 0n);
  const read = boundReader(type);
  const [min, max] = nulls === rows ? [] : statistics?.min_value === undefined || statistics.max_value === undefined
    || statistics.is_min_value_exact === false || statistics.is_max_value_exact === false
    ? exactBounds(values, comparator(type)) : [read(statistics.min_value), read(statistics.max_value)];
  addSummary(summary, type, { values: rows, nulls, min, max, bytes: Number(meta.total_compressed_size), uncompressedBytes: Number(meta.total_uncompressed_size) });
}

/** @internal Codecs by the names that Hudi gives them. */
export function parquetCodec(name: string): string {
  const codec = name.trim().toLowerCase();
  const known = codec === '' ? 'uncompressed' : codec;
  if (!(parquetFormat.parquetCodecs as readonly string[]).some((other) => other.toLowerCase() === known)) {
    throw invalid(`hoodie.parquet.compression.codec=${name} is not a Parquet codec`);
  }
  return known;
}
