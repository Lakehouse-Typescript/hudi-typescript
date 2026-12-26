import { parquetFooter, parquetReadChunks, parquetReadLayout, parquetSchema, variantShredded } from 'parquet-typescript/internal';
import type { parquetTypes } from 'parquet-typescript/internal';
import { boundConverter } from './column-range.js';
import { corrupt, HudiError, UnsupportedHudiFeatureError } from './errors.js';
import type { ColumnSummary } from './parquet-write.js';
import type { RangeOf, ValueRange } from './predicate.js';
import { storedField } from './schema.js';
import type { HudiField, HudiStruct, HudiType } from './schema.js';
import type { HudiStorage } from './storage.js';
import { decodeUtf8 } from './text.js';
import { decodeUnscaled, defaultValue, floorDiv, requireConverter, same } from './values.js';
import type { Convert } from './values.js';
import { joinVectors } from './vectors.js';

type SchemaElement = parquetTypes.SchemaElement;
type SchemaTree = parquetTypes.SchemaTree;
type FileMetaData = parquetTypes.FileMetaData;
type ColumnData = parquetTypes.ColumnData;
type ColumnMetaData = parquetTypes.ColumnMetaData;

/** @internal One column of a batch: an array or typed array with null for missing values. */
export type ColumnVector = ArrayLike<unknown>;

/** @internal The pages of a column in a row group, and what the footer says about them. */
export interface StoredChunk {
  readonly bytes: Uint8Array;
  /** Where the bytes start in the file. */
  readonly start: number;
  readonly metadata: Readonly<parquetTypes.ColumnMetaData>;
}

/** @internal Random access to the bytes of one file. */
export interface ByteSource {
  readonly size: number;
  read(start: number, end: number): Promise<Uint8Array>;
}

/** @internal */
export function bytesSource(bytes: Uint8Array): ByteSource {
  return { size: bytes.length, read: async (start, end) => bytes.subarray(start, end) };
}

const wholeFileBytes = 1 << 20;
const footerBytes = 256 << 10;

/** @internal Reads a stored file in ranges, or at once when it is small. */
export function storageSource(storage: HudiStorage, key: string, size: number, signal?: AbortSignal): ByteSource {
  let whole: Promise<Uint8Array> | undefined;
  return {
    size,
    async read(start, end) {
      if (size <= wholeFileBytes) {
        whole ??= storage.read(key, undefined, signal);
        const bytes = await whole;
        if (bytes.length !== size) {throw new HudiError('IO_FAILURE', `${key} has ${bytes.length} bytes instead of ${size}`);}
        return bytes.subarray(start, end);
      }
      const bytes = await storage.read(key, { start, end }, signal);
      if (bytes.length !== end - start) {throw new HudiError('IO_FAILURE', `Incomplete read of ${key}`);}
      return bytes;
    },
  };
}

function toArrayBuffer(bytes: Uint8Array): ArrayBuffer {
  if (bytes.byteOffset === 0 && bytes.byteLength === bytes.buffer.byteLength && bytes.buffer instanceof ArrayBuffer) {return bytes.buffer;}
  return bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength) as ArrayBuffer;
}

/** @internal */
export interface RowGroupInfo {
  readonly index: number;
  readonly start: number;
  readonly rows: number;
}

const limits = { parquetStoredPageBytes: 1 << 30, parquetDecodedPageBytes: 1 << 30, parquetPageValues: 1 << 28 } as const;
const stringLogical = new Set(['STRING', 'ENUM', 'JSON']);
const stringConverted = new Set(['UTF8', 'ENUM', 'JSON']);

function isString({ converted_type: converted, logical_type: logical }: SchemaElement): boolean {
  return logical ? stringLogical.has(logical.type) : converted !== undefined && stringConverted.has(converted);
}

/** Keeps only the annotations that decide how bytes and lists decode, so every other value comes back as stored. */
function physicalElement(element: SchemaElement): SchemaElement {
  const { converted_type: converted, logical_type: logical, ...rest } = element;
  if (element.type === 'BYTE_ARRAY' && isString(element)) {return { ...rest, converted_type: 'UTF8' };}
  if (element.type === undefined && (converted === 'LIST' || logical?.type === 'LIST')) {return { ...rest, converted_type: 'LIST' };}
  return rest;
}

interface Bound {
  readonly type: HudiType;
  /** Turns a decoded value into the package's own form. Never sees null. */
  readonly read: Convert;
}

const byteArrays = new Set(['BYTE_ARRAY', 'FIXED_LEN_BYTE_ARRAY']);

function decimalOf({ logical_type: logical, converted_type: converted, precision, scale }: SchemaElement) {
  if (logical?.type === 'DECIMAL') {return { precision: logical.precision, scale: logical.scale };}
  return converted === 'DECIMAL' ? { precision: precision ?? 0, scale: scale ?? 0 } : undefined;
}

const nanosToMicros: Convert = (value) => floorDiv(value as bigint, 1000n);

function bindTimestamp(element: SchemaElement): Bound | undefined {
  const { logical_type: logical, converted_type: converted } = element;
  if (logical?.type === 'TIMESTAMP') {
    const local = !logical.isAdjustedToUTC;
    if (logical.unit === 'MILLIS') {return { type: local ? 'timestamp_ntz_millis' : 'timestamp_millis', read: same };}
    return { type: local ? 'timestamp_ntz' : 'timestamp', read: logical.unit === 'NANOS' ? nanosToMicros : same };
  }
  if (converted === 'TIMESTAMP_MILLIS') {return { type: 'timestamp_millis', read: same };}
  if (converted === 'TIMESTAMP_MICROS') {return { type: 'timestamp', read: same };}
  if (logical?.type === 'TIME' || converted === 'TIME_MICROS') {
    return { type: 'time_micros', read: logical?.type === 'TIME' && logical.unit === 'NANOS' ? nanosToMicros : same };
  }
  return undefined;
}

function bindPrimitive(element: SchemaElement): Bound {
  const { type, logical_type: logical, converted_type: converted } = element;
  const decimal = decimalOf(element);
  if (decimal) {
    const read: Convert = byteArrays.has(type ?? '') ? (value) => decodeUnscaled(value as Uint8Array) : (value) => BigInt(value as number | bigint);
    return { type: { type: 'decimal', ...decimal, ...(type === 'FIXED_LEN_BYTE_ARRAY' && element.type_length !== undefined && { size: element.type_length }) }, read };
  }
  switch (type) {
    case 'BOOLEAN': return { type: 'boolean', read: same };
    case 'INT32':
      if (logical?.type === 'DATE' || converted === 'DATE') {return { type: 'date', read: same };}
      if (logical?.type === 'TIME' || converted === 'TIME_MILLIS') {return { type: 'time_millis', read: same };}
      return { type: 'int', read: same };
    case 'INT64': return bindTimestamp(element) ?? { type: 'long', read: same };
    case 'INT96': return { type: 'timestamp', read: nanosToMicros };
    case 'FLOAT': return { type: 'float', read: same };
    case 'DOUBLE': return { type: 'double', read: same };
    case 'BYTE_ARRAY': return { type: isString(element) ? 'string' : 'binary', read: same };
    case 'FIXED_LEN_BYTE_ARRAY': return { type: { type: 'fixed', size: element.type_length ?? 0 }, read: same };
    default: throw corrupt(`Parquet column ${element.name} has no type`);
  }
}

function isNullable({ repetition_type: repetition }: SchemaElement): boolean {
  return repetition !== 'REQUIRED';
}

function bindFields(children: readonly SchemaTree[]): { fields: HudiField[]; read: Convert } {
  const parts = children.map((child) => ({ name: child.element.name, nullable: isNullable(child.element), ...bind(child) }));
  const fields = parts.map(({ name, nullable, type }) => ({ name, nullable, type }));
  if (parts.every(({ read }) => read === same)) {return { fields, read: same };}
  return {
    fields,
    read: (value) => {
      const result: Record<string, unknown> = {};
      for (const { name, read } of parts) {
        const item = (value as Record<string, unknown>)[name];
        result[name] = item === null || item === undefined ? null : read(item);
      }
      return result;
    },
  };
}

function bindList(element: SchemaTree): Bound {
  // Older writers repeat the element itself instead of a group around it.
  const repeated = element.element.repetition_type === 'REPEATED';
  const item = repeated && element.element.type !== undefined ? bindPrimitive(element.element) : bind(element);
  const type: HudiType = { type: 'array', element: item.type, elementNullable: isNullable(element.element) && !repeated };
  if (item.read === same) {return { type, read: same };}
  return { type, read: (value) => (value as unknown[]).map((entry) => entry === null || entry === undefined ? null : item.read(entry)) };
}

function bindMap(node: SchemaTree): Bound {
  const entries = node.children[0];
  const [key, value] = entries?.children ?? [];
  if (!entries || !key || !value) {throw corrupt(`Parquet map ${node.element.name} has no key and value`);}
  const item = bind(value);
  const { name: entriesName } = entries.element;
  const { name: keyName } = key.element;
  const { name: valueName } = value.element;
  return {
    type: { type: 'map', value: item.type, valueNullable: isNullable(value.element) },
    read: (stored) => {
      const result = new Map<string, unknown>();
      for (const entry of ((stored as Record<string, unknown>)[entriesName] ?? []) as Record<string, unknown>[]) {
        const raw = entry[valueName];
        result.set(String(entry[keyName]), raw === null || raw === undefined ? null : item.read(raw));
      }
      return result;
    },
  };
}

function isVariant(node: SchemaTree): boolean {
  return node.element.logical_type?.type === 'VARIANT';
}

function bindVariant(node: SchemaTree): Bound {
  const aliases = parquetReadLayout.parquetAliases(node);
  return {
    type: 'variant',
    read: (value) => {
      const { metadata, value: bytes } = variantShredded.parquetVariant(node, value, aliases);
      return { metadata, value: bytes };
    },
  };
}

function bind(node: SchemaTree): Bound {
  const { element, children } = node;
  if (element.type !== undefined) {
    if (element.repetition_type === 'REPEATED') {
      const item = bindPrimitive(element);
      return { type: { type: 'array', element: item.type, elementNullable: false }, read: (value) => (value as unknown[]).map(item.read) };
    }
    return bindPrimitive(element);
  }
  if (isVariant(node)) {return bindVariant(node);}
  const { converted_type: converted, logical_type: logical } = element;
  if (converted === 'LIST' || logical?.type === 'LIST') {
    const item = parquetSchema.parquetListElement(node);
    if (!item) {throw corrupt(`Parquet list ${element.name} has no element`);}
    return bindList(item);
  }
  if (converted === 'MAP' || converted === 'MAP_KEY_VALUE' || logical?.type === 'MAP') {return bindMap(node);}
  const { fields, read } = bindFields(children);
  return { type: { type: 'struct', fields }, read };
}

/** Makes one vector of a column's pages. */
function joinChunks(chunks: readonly ColumnData[] | undefined, rows: number, column: string): ColumnVector {
  const parts = (chunks ?? []).map(({ rowStart, rowEnd, columnData }) => {
    if (!Array.isArray(columnData) && !ArrayBuffer.isView(columnData)) {
      throw new UnsupportedHudiFeatureError(`Column ${column} came back in an unknown form`);
    }
    return { rowStart, rowEnd, values: columnData as unknown as ColumnVector };
  });
  parts.sort((left, right) => left.rowStart - right.rowStart);
  let next = 0;
  for (const { rowStart, rowEnd, values } of parts) {
    if (rowStart !== next || values.length !== rowEnd - rowStart) {throw corrupt(`Column ${column} has gaps`);}
    next = rowEnd;
  }
  if (next !== rows) {throw corrupt(`Column ${column} has ${next} rows instead of ${rows}`);}
  return joinVectors(parts.map(({ values }) => values), rows);
}

/** @internal An array that repeats one value, for columns a file does not have. */
export function constantVector(value: unknown, length: number): ColumnVector {
  return Array<unknown>(length).fill(value);
}

/** The element of a column that has at most one value per row. */
function leafOf(tree: SchemaTree, path: readonly string[]): SchemaElement | undefined {
  let node: SchemaTree | undefined = tree;
  for (const name of path) {
    node = node.children.find(({ element }) => element.name === name);
    if (!node || node.element.repetition_type === 'REPEATED') {return undefined;}
  }
  return node.element.type === undefined ? undefined : node.element;
}

const signed = new Set(['INT32', 'INT64']);

function chunkRange(element: SchemaElement, stored: parquetTypes.Statistics & { readonly nan_count?: bigint | undefined }, rows: number, type: HudiType, creator = ''): ValueRange | undefined {
  if (stored.null_count === undefined) {return undefined;}
  const nulls = stored.null_count > 0n;
  if (stored.null_count === BigInt(rows)) {return { nulls, values: false };}
  const { type: own, read } = bindPrimitive(element);
  const convert = boundConverter(own, type);
  // Old writers ordered bytes as signed numbers in the fields without `_value`.
  const [min, max] = signed.has(element.type ?? '') ? [stored.min_value ?? stored.min, stored.max_value ?? stored.max]
    : [stored.min_value, stored.max_value];
  if (!convert || min === undefined || max === undefined) {return undefined;}
  const [low, high] = [min, max].map((bound) => {
    const value = own === 'string' ? decodeUtf8(bound as Uint8Array) : read(bound);
    // A bound cut short within a character.
    return typeof value === 'string' && value.includes('\ufffd') ? undefined : convert(value);
  });
  if (low === undefined || high === undefined) {return undefined;}
  // Without a count of NaN, only the Java library is known to take it for the biggest value.
  const heedsNaN = own !== 'float' && own !== 'double' || (stored.nan_count === undefined ? creator.startsWith('parquet-mr ') : stored.nan_count === 0n);
  return { min: low, max: high, nulls, values: true, heedsNaN };
}

/** Where the pages of a column are in the file. */
function chunkBytes({ dictionary_page_offset: dictionary, data_page_offset: data, total_compressed_size: size }: ColumnMetaData): [number, number] {
  const start = Number(dictionary !== undefined && dictionary > 0n && dictionary < data ? dictionary : data);
  return [start, start + Number(size)];
}

/** Bytes that a row group's columns occupy, joined where the gaps between them are small. */
function plannedRanges(metadata: FileMetaData, group: number, names: ReadonlySet<string>): [number, number][] {
  const ranges: [number, number][] = [];
  for (const { meta_data: column } of metadata.row_groups[group]?.columns ?? []) {
    if (!column || !names.has(column.path_in_schema[0] ?? '')) {continue;}
    ranges.push(chunkBytes(column));
  }
  ranges.sort((left, right) => left[0] - right[0]);
  const joined: [number, number][] = [];
  for (const [start, end] of ranges) {
    const last = joined.at(-1);
    if (last && start - last[1] <= 64 << 10 && end - last[0] <= 64 << 20) {last[1] = Math.max(last[1], end);}
    else {joined.push([start, end]);}
  }
  return joined;
}

/** @internal Compressed pages held only while rewriting one row group. */
export interface PageRange {
  readonly start: number;
  readonly bytes: Uint8Array;
}

function findBytes(parts: readonly PageRange[]) {
  return (start: number, end: number): Uint8Array | undefined => {
    const part = parts.find((candidate) => candidate.start <= start && end <= candidate.start + candidate.bytes.length);
    return part?.bytes.subarray(start - part.start, end - part.start);
  };
}

/** @internal An opened Parquet file. */
export class ParquetFile {
  /** What the file holds, taken from its physical schema. */
  readonly schema: HudiStruct;
  readonly rows: number;
  readonly groups: readonly RowGroupInfo[];
  private readonly bound = new Map<string, Bound>();
  private readonly physical: FileMetaData;

  private readonly tree: SchemaTree;

  private constructor(private readonly source: ByteSource, readonly metadata: FileMetaData, private readonly footerStart: number) {
    const tree = parquetSchema.parquetSchema({ schema: metadata.schema });
    this.tree = tree;
    const fields: HudiField[] = [];
    for (const child of tree.children) {
      const part = bind(child);
      this.bound.set(child.element.name, part);
      fields.push({ name: child.element.name, type: part.type, nullable: isNullable(child.element) });
    }
    this.schema = { type: 'struct', fields };
    this.physical = { ...metadata, schema: metadata.schema.map(physicalElement) };
    let start = 0;
    this.groups = metadata.row_groups.map((group, index) => {
      const rows = Number(group.num_rows);
      const info = { index, start, rows };
      start += rows;
      return info;
    });
    this.rows = start;
    if (BigInt(start) !== metadata.num_rows) {throw corrupt('A Parquet file has row groups that do not add up to its row count');}
  }

  static async open(source: ByteSource): Promise<ParquetFile> {
    const { size } = source;
    if (size < 12) {throw corrupt('A Parquet file is cut off');}
    let start = Math.max(0, size - footerBytes);
    let tail = await source.read(start, size);
    const magic = decodeUtf8(tail, tail.length - 4);
    if (magic === 'PARE') {throw new UnsupportedHudiFeatureError('Encrypted Parquet files are not supported');}
    const length = new DataView(tail.buffer, tail.byteOffset + tail.length - 8, 4).getUint32(0, true);
    if (magic !== 'PAR1' || length === 0 || length > size - 12) {throw corrupt('A Parquet file has no valid footer');}
    const footerStart = size - 8 - length;
    if (footerStart < start) {
      start = footerStart;
      tail = await source.read(start, size);
    }
    const { metadata } = parquetFooter.parseParquetFooter(tail.subarray(footerStart - start, -8), false, 1 << 30);
    return new ParquetFile(source, metadata, footerStart);
  }

  /** A value of the footer's key-value metadata. */
  property(key: string): string | undefined {
    return this.metadata.key_value_metadata?.find((entry) => entry.key === key)?.value;
  }

  /** What the footer says about the values in a row group, under the names that the file has for its columns. */
  ranges(group: RowGroupInfo): RangeOf {
    const chunks = this.metadata.row_groups[group.index]?.columns ?? [];
    return (column, type) => {
      const chunk = chunks.find(({ meta_data: data }) => data?.path_in_schema.join('.') === column)?.meta_data;
      const element = chunk && leafOf(this.tree, chunk.path_in_schema);
      return element && chunk.statistics && chunkRange(element, chunk.statistics, group.rows, type, this.metadata.created_by);
    };
  }

  /** What the footer says about one column of a row group. Undefined when it leaves out something. */
  summary(group: RowGroupInfo, { name, type }: Pick<HudiField, 'name' | 'type'>): ColumnSummary | undefined {
    const chunk = this.metadata.row_groups[group.index]?.columns.find(({ meta_data: data }) => data?.path_in_schema.join('.') === name)?.meta_data;
    const range = chunk && this.ranges(group)(name, type);
    if (!range || !range.heedsNaN && range.values) {return undefined;}
    const { statistics, total_compressed_size: size, total_uncompressed_size: plainSize } = chunk;
    return {
      min: range.min, max: range.max, values: group.rows, nulls: Number(statistics?.null_count ?? 0n), bytes: Number(size), uncompressedBytes: Number(plainSize),
    };
  }

  /** Bytes that a column takes in a row group. */
  sizes(group: RowGroupInfo, name: string): { readonly bytes: number; readonly uncompressedBytes: number } {
    const own = this.metadata.row_groups[group.index]?.columns.filter(({ meta_data: data }) => data?.path_in_schema[0] === name) ?? [];
    const sum = (part: 'total_compressed_size' | 'total_uncompressed_size'): number => own.reduce((total, { meta_data: data }) => total + Number(data?.[part] ?? 0n), 0);
    return { bytes: sum('total_compressed_size'), uncompressedBytes: sum('total_uncompressed_size') };
  }

  /**
   * Reads the wanted columns of one row group. Columns the file does not have get their default.
   * A rewrite can retain the compressed pages to copy unchanged columns without reading them again.
   */
  async readGroup(group: RowGroupInfo, wanted: readonly HudiField[], signal?: AbortSignal, retain?: PageRange[]): Promise<ColumnVector[]> {
    const names = new Set(wanted.flatMap((field) => storedField(this.schema, field)?.name ?? []));
    const decoded = names.size > 0 && group.rows > 0 ? await this.decode(group, names, signal, retain) : new Map<string, ColumnData[]>();
    const vectors = new Map<string, ColumnVector>();
    return wanted.map((field) => {
      const stored = storedField(this.schema, field)?.name;
      const part = stored === undefined ? undefined : this.bound.get(stored);
      if (stored === undefined || !part) {return constantVector(defaultValue(field.default, field.type), group.rows);}
      let raw = vectors.get(stored);
      if (!raw) {
        raw = group.rows === 0 ? [] : joinChunks(decoded.get(stored), group.rows, stored);
        vectors.set(stored, raw);
      }
      return convertVector(raw, part.read, requireConverter(part.type, field.type, field.name));
    });
  }

  /** Loads the bytes of some columns of a row group. */
  private async bytes(
    group: RowGroupInfo, names: ReadonlySet<string>, signal?: AbortSignal, retain?: PageRange[],
  ): Promise<(start: number, end: number) => Uint8Array | undefined> {
    const parts = await Promise.all(plannedRanges(this.physical, group.index, names).map(async ([start, end]) => {
      const bytes = await this.source.read(start, Math.min(end, this.footerStart));
      return { start, bytes };
    }));
    signal?.throwIfAborted();
    if (retain) {for (const part of parts) {retain.push(part);}}
    return findBytes(parts);
  }

  /** What the file's own schema says about a top-level column and the fields in it. */
  elements(name: string): readonly SchemaElement[] {return selectElements(this.metadata.schema, new Set([name])).slice(1);}

  /** Bytes of a row group, before they were compressed. */
  bytesOf(group: RowGroupInfo): number {return Number(this.metadata.row_groups[group.index]?.total_byte_size ?? 0n);}

  /** Columns of a row group as they are in the file, by name. Undefined where parts of them are somewhere else. */
  async storedColumns(
    group: RowGroupInfo, names: ReadonlySet<string>, signal?: AbortSignal, retained?: readonly PageRange[],
  ): Promise<ReadonlyMap<string, readonly StoredChunk[]> | undefined> {
    const chunks = (this.metadata.row_groups[group.index]?.columns ?? []).filter(({ meta_data: data }) => !data || names.has(data.path_in_schema[0] ?? ''));
    if (chunks.some((chunk) => !chunk.meta_data || chunk.file_path !== undefined || chunk.crypto_metadata || chunk.encrypted_column_metadata)) {return undefined;}
    const find = retained ? findBytes(retained) : await this.bytes(group, names, signal);
    const result = new Map<string, StoredChunk[]>();
    for (const { meta_data: data } of chunks) {
      const metadata = data as ColumnMetaData;
      const [start, end] = chunkBytes(metadata);
      const bytes = find(start, end);
      if (!bytes) {return undefined;}
      const [name] = metadata.path_in_schema as [string];
      const own = result.get(name);
      if (own) {own.push({ start, bytes, metadata });} else {result.set(name, [{ start, bytes, metadata }]);}
    }
    return result;
  }

  private async decode(group: RowGroupInfo, names: ReadonlySet<string>, signal?: AbortSignal, retain?: PageRange[]): Promise<Map<string, ColumnData[]>> {
    const { source, physical } = this;
    const stored = physical.row_groups[group.index] as parquetTypes.RowGroup;
    const find = await this.bytes(group, names, signal, retain);
    const schema = selectElements(physical.schema, names);
    const columns = stored.columns.filter((column) => names.has(column.meta_data?.path_in_schema[0] ?? ''));
    return parquetReadChunks.readParquetChunks({
      file: {
        byteLength: source.size,
        slice(start: number, end = source.size) {
          const found = find(start, end);
          return found ? toArrayBuffer(found) : source.read(start, end).then(toArrayBuffer);
        },
      },
      metadata: { ...physical, schema, row_groups: [{ ...stored, columns }], num_rows: stored.num_rows },
      columns: [...names],
      readLimits: limits,
      ...(signal && { signal }),
    });
  }
}

/** The root of a schema with some of the top-level columns. */
function selectElements([root, ...elements]: readonly SchemaElement[], names: ReadonlySet<string>): SchemaElement[] {
  const result: SchemaElement[] = [];
  let count = 0;
  let cursor = 0;
  while (cursor < elements.length) {
    const start = cursor;
    let pending = 1;
    while (pending > 0 && cursor < elements.length) {pending += (elements[cursor++]?.num_children ?? 0) - 1;}
    if (names.has(elements[start]?.name ?? '')) {
      result.push(...elements.slice(start, cursor));
      count++;
    }
  }
  return [{ ...root as SchemaElement, num_children: count }, ...result];
}

function convertVector(values: ColumnVector, read: Convert, convert: Convert): ColumnVector {
  if (read === same && convert === same) {return values;}
  const result: unknown[] = Array(values.length);
  for (let index = 0; index < values.length; index++) {
    const value = values[index];
    if (value === null || value === undefined) {result[index] = null; continue;}
    const own = read === same ? value : read(value);
    result[index] = convert === same ? own : convert(own);
  }
  return result;
}
