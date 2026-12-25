import { parquetFormat, parquetWriteByte, parquetWriteCompression, parquetWriteFile, parquetWriteFragments } from 'parquet-typescript/internal';
import type { parquetTypes } from 'parquet-typescript/internal';
import { invalid, UnsupportedHudiFeatureError } from './errors.js';
import { comparator } from './ordering.js';
import type { Compare } from './ordering.js';
import type { ColumnVector } from './parquet-read.js';
import { blobStruct, decimalWidth, vectorBytes } from './schema.js';
import type { HudiField, HudiStruct, HudiType } from './schema.js';
import { decodeUtf8, encodeUtf8 } from './text.js';
import { decodeUnscaled } from './values.js';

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
  readonly groupRows: number;
}

interface Column {
  readonly field: HudiField;
  readonly schema: SchemaElement[];
  readonly properties: Readonly<Record<string, string>>;
  readonly write: Write | undefined;
  readonly summary: { values: number; nulls: number; min: unknown; max: unknown; bytes: number; uncompressedBytes: number } | undefined;
}

type Chunk = ReturnType<typeof parquetWriteFragments.encodeColumnFragment>['group']['columns'][number];

const ordered = new Set(['decimal', 'enum', 'fixed']);

/** Bounds of values that the encoder keeps none of, or only the start. */
function exactBounds(values: ColumnVector, compare: Compare): [unknown, unknown] {
  let min: unknown;
  let max: unknown;
  for (let row = 0; row < values.length; row++) {
    const value = values[row];
    if (value === null || value === undefined) {continue;}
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
  private buffer: unknown[][] | undefined;
  private written = 0;

  constructor(readonly schema: HudiStruct, private readonly options: ParquetWriteOptions) {
    const { codec, level, pageBytes, dictionary, distinct } = options;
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
        summary: simple ? { values: 0, nulls: 0, min: undefined, max: undefined, bytes: 0, uncompressedBytes: 0 } : undefined,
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
  get rows(): number {return this.written + (this.buffer?.[0]?.length ?? 0);}

  /** Bytes of the row groups so far. */
  get size(): number {return this.output.position;}

  /** Rows in the row groups so far. */
  get flushedRows(): number {return this.written;}

  /** Adds rows, given by column. */
  append(columns: readonly ColumnVector[], rows: number): void {
    const { groupRows } = this.options;
    let start = 0;
    while (start < rows) {
      const waiting = this.buffer?.[0]?.length ?? 0;
      if (waiting === 0 && rows - start >= groupRows) {
        this.writeGroup(columns.map((values) => slice(values, start, start + groupRows)), groupRows);
        start += groupRows;
        continue;
      }
      const end = Math.min(rows, start + groupRows - waiting);
      const buffer = this.buffer ??= columns.map(() => []);
      for (const [index, values] of columns.entries()) {
        const target = buffer[index] as unknown[];
        for (let row = start; row < end; row++) {target.push(values[row]);}
      }
      start = end;
      if ((buffer[0] as unknown[]).length === groupRows) {this.flush();}
    }
  }

  private flush(): void {
    const { buffer } = this;
    this.buffer = undefined;
    const rows = buffer?.[0]?.length ?? 0;
    if (buffer && rows > 0) {this.writeGroup(buffer, rows);}
  }

  private writeGroup(vectors: readonly ColumnVector[], rows: number): void {
    const fragments = this.columns.map(({ field, schema, properties, write, summary }, index) => {
      const values = vectors[index] as ColumnVector;
      const data = write ? Array.from(values, (value) => value === null || value === undefined ? null : write(value)) : values;
      const fragment = parquetWriteFragments.encodeColumnFragment({
        schema, columns: [{ name: field.name, data: data as unknown[] }], count: rows, properties,
      });
      for (const chunk of fragment.group.columns) {dropUnsafeBounds(chunk);}
      if (summary) {summarize(summary, field.type, fragment.group.columns[0] as Chunk, values, rows);}
      return fragment;
    });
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

function summarize(summary: NonNullable<Column['summary']>, type: HudiType, { meta_data: { statistics, ...meta } }: Chunk, values: ColumnVector, rows: number): void {
  const nulls = Number(statistics?.null_count ?? 0n);
  summary.values += rows;
  summary.nulls += nulls;
  summary.bytes += Number(meta.total_compressed_size);
  summary.uncompressedBytes += Number(meta.total_uncompressed_size);
  if (nulls === rows) {return;}
  const read = boundReader(type);
  const compare = comparator(type);
  const [min, max] = statistics?.min_value === undefined || statistics.max_value === undefined
    || statistics.is_min_value_exact === false || statistics.is_max_value_exact === false
    ? exactBounds(values, compare) : [read(statistics.min_value), read(statistics.max_value)];
  if (summary.min === undefined || compare(min, summary.min) < 0) {summary.min = min;}
  if (summary.max === undefined || compare(max, summary.max) > 0) {summary.max = max;}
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
