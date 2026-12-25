import type * as LanceSdk from 'lance-typescript';
import type { LanceFieldDescriptor, LanceFileReader, LancePageMetadata, LancePrimitiveLevelPage } from 'lance-typescript';
import { corrupt, HudiError, UnsupportedHudiFeatureError } from './errors.js';
import { mapParallel } from './parallel.js';
import { constantVector } from './parquet-read.js';
import type { ByteSource, ColumnVector, RowGroupInfo } from './parquet-read.js';
import type { RangeOf } from './predicate.js';
import { blobStruct, sameType, storedField, vectorBytes } from './schema.js';
import type { HudiField, HudiStruct, HudiType, HudiVector } from './schema.js';
import { decodeUtf8 } from './text.js';
import { defaultValue, floorDiv, requireConverter, same } from './values.js';
import type { Convert } from './values.js';

const tailBytes = 256 << 10;
const groupRows = 1 << 17;
/** Bytes of the file that a row group covers at most, on average. */
const groupBytes = 32 << 20;
/** A value takes a bit of the file or more, except for this many that may take nothing. */
const spareEntries = 1 << 20;
/** Values to hold at once, and those with levels, which take far more memory. */
const maxEntries = 1 << 26;
const maxNestedEntries = 1 << 24;

function unsupported(what: string): UnsupportedHudiFeatureError {
  return new UnsupportedHudiFeatureError(`${what} of a Lance file cannot be read`);
}

function loadLance(): Promise<typeof LanceSdk> {
  return import('lance-typescript').catch((cause: unknown) => {
    throw new HudiError('INVALID_OPERATION', 'Lance files need lance-typescript. Install it with: npm install lance-typescript', { cause });
  });
}

function generate<T>(count: number, make: (index: number) => T): T[] {
  const result = Array<T>(count);
  for (let index = 0; index < count; index++) {result[index] = make(index);}
  return result;
}

type View = (bytes: Uint8Array, count: number) => ColumnVector;

interface Leaf {
  readonly type: HudiType;
  /** Size of a value that is stored as is. */
  readonly bits?: number;
  /** Values stored one after the other. */
  readonly view?: View;
  /** Turns a value of `view` or of lance-typescript into the package's own form. Never sees null. */
  readonly read: Convert;
}

type NumberArray = new (buffer: ArrayBufferLike, offset: number, length: number) => ColumnVector;

function numbers(type: HudiType, size: number, NumberArray: NumberArray, read: Convert = same): Leaf {
  return {
    type, bits: size * 8, read,
    view(bytes, count) {
      const { buffer, byteOffset } = bytes.byteOffset % size === 0 ? bytes : new Uint8Array(bytes);
      return new NumberArray(buffer, byteOffset, count);
    },
  };
}

function pieces(size: number): View {
  return (bytes, count) => generate(count, (index) => new Uint8Array(bytes.buffer, bytes.byteOffset + index * size, size));
}

function readDecimals(bytes: Uint8Array, count: number): bigint[] {
  const words = numbers('long', 8, BigInt64Array).view!(bytes, count * 2) as BigInt64Array;
  return generate(count, (index) => {
    const low = words[index * 2]!;
    const high = words[index * 2 + 1]!;
    return (high === 0n && low >= 0n) || (high === -1n && low < 0n) ? low : (high << 64n) | BigInt.asUintN(64, low);
  });
}

function readBooleans(bytes: Uint8Array, count: number): boolean[] {
  return generate(count, (index) => hasBit(bytes, index));
}

function hasBit(bytes: Uint8Array, index: number): boolean {
  return (bytes[index >> 3]! >> (index & 7) & 1) === 1;
}

const thousandth: Convert = (value) => floorDiv(value as bigint, 1000n);
/** lance-typescript hands out Node.js buffers. */
const plainBytes: Convert = (value) => {
  const { buffer, byteOffset, length } = value as Uint8Array;
  return new Uint8Array(buffer, byteOffset, length);
};

const simpleLeaves: Readonly<Record<string, Leaf>> = {
  null: { type: 'null', read: same },
  bool: { type: 'boolean', bits: 1, view: readBooleans, read: same },
  int8: numbers('int', 1, Int8Array), uint8: numbers('int', 1, Uint8Array),
  int16: numbers('int', 2, Int16Array), uint16: numbers('int', 2, Uint16Array),
  int32: numbers('int', 4, Int32Array), uint32: numbers('long', 4, Uint32Array, (value) => BigInt(value as number)),
  int64: numbers('long', 8, BigInt64Array),
  halffloat: { type: 'float', read: same }, float: numbers('float', 4, Float32Array), double: numbers('double', 8, Float64Array),
  'date32:day': numbers('date', 4, Int32Array),
  'time32:s': numbers('time_millis', 4, Int32Array, (value) => value as number * 1000),
  'time32:ms': numbers('time_millis', 4, Int32Array),
  'time64:us': numbers('time_micros', 8, BigInt64Array), 'time64:ns': numbers('time_micros', 8, BigInt64Array, thousandth),
  string: { type: 'string', read: same }, large_string: { type: 'string', read: same },
  binary: { type: 'binary', read: plainBytes }, large_binary: { type: 'binary', read: plainBytes },
};
const vectorLeaves: Readonly<Record<string, HudiVector['element']>> = { float: 'float', double: 'double', int8: 'int8' };

/** The type behind Lance's name for it, such as `timestamp:us:UTC` or `decimal:128:10:2`. */
function leafOf({ name, logicalType }: LanceFieldDescriptor): Leaf {
  if (Object.hasOwn(simpleLeaves, logicalType)) {return simpleLeaves[logicalType]!;}
  const [kind, first = '', second = '', third] = logicalType.split(':');
  if (kind === 'timestamp') {
    const micros = first === 'us' || first === 'ns';
    const type = `timestamp${second === '-' ? '_ntz' : ''}${micros ? '' : '_millis'}` as const;
    if (micros || first === 'ms') {return numbers(type, 8, BigInt64Array, first === 'ns' ? thousandth : same);}
    if (first === 's') {return numbers(type, 8, BigInt64Array, (value) => value as bigint * 1000n);}
  }
  if (kind === 'decimal' && first === '128') {
    const type = { type: 'decimal', precision: Number(second), scale: Number(third) } as const;
    if (type.precision >= 1 && type.precision <= 38 && type.scale >= 0 && type.scale <= 38) {
      return { type, bits: 128, view: readDecimals, read: same };
    }
  }
  const size = Number(kind === 'fixed_size_list' ? second : first);
  if (Number.isSafeInteger(size) && size > 0 && size < 1 << 28) {
    if (kind === 'fixed_size_binary') {return { type: { type: 'fixed', size }, bits: size * 8, view: pieces(size), read: plainBytes };}
    const element = kind === 'fixed_size_list' && Object.hasOwn(vectorLeaves, first) ? vectorLeaves[first] : undefined;
    if (element) {
      const type = { type: 'vector', dimension: size, element } as const;
      return { type, bits: vectorBytes(type) * 8, view: pieces(vectorBytes(type)), read: same };
    }
  }
  throw unsupported(`Column ${name} (${logicalType})`);
}

function vectorOf(value: unknown, { element, dimension }: HudiVector): Uint8Array {
  const items = value as readonly (number | null)[];
  if (items.length !== dimension || items.includes(null)) {throw corrupt('A vector has missing elements');}
  const numbers = new ({ float: Float32Array, double: Float64Array, int8: Int8Array })[element](items as number[]);
  return new Uint8Array(numbers.buffer);
}

/** A field with everything below it. */
interface Node {
  readonly name: string;
  readonly nullable: boolean;
  readonly logicalType: string;
  readonly kind: 'leaf' | 'struct' | 'list' | 'map' | 'blob';
  readonly type: HudiType;
  /** Physical column of the field, or of the first leaf below it when only leaves have one. */
  readonly column: number;
  readonly children: readonly Node[];
  readonly leaf?: Leaf;
  /** The column stores where its values are in the file instead of the values. */
  readonly outside: boolean;
  /** Leaves below the field, and the path to the first one: how many fields and how many of them lists. */
  readonly leaves: readonly Node[];
  readonly height: number;
  readonly lists: number;
}

const storedBlob: HudiStruct = {
  type: 'struct', fields: blobStruct.fields.map((field) => field.name === 'type' ? { ...field, type: 'string' } : field),
};

/** Turns Lance's flat list of fields into a tree. Only Lance 2.0 gives lists and structs a column of their own. */
function buildNodes(fields: readonly LanceFieldDescriptor[], columns: number, parentColumns: boolean): readonly Node[] {
  const below = new Map<number, LanceFieldDescriptor[]>([[-1, []]]);
  for (const field of fields) {
    const siblings = below.get(field.parentId);
    if (!siblings || below.has(field.id)) {throw corrupt(`Lance field ${field.name} has no place in the schema`);}
    siblings.push(field);
    below.set(field.id, []);
  }
  let next = 0;
  const build = (field: LanceFieldDescriptor): Node => {
    const { name, nullable, logicalType, metadata } = field;
    const inner = below.get(field.id)!;
    const column = next;
    const base = { name, nullable, logicalType, column, outside: metadata.has('lance-encoding:blob') };
    if (inner.length === 0 && logicalType !== 'struct') {
      next++;
      const found = leafOf(field);
      const leaf = base.outside ? { type: found.type, read: same } : found;
      const leaves: Node[] = [];
      const node: Node = { ...base, kind: 'leaf', type: leaf.type, leaf, children: [], leaves, height: 0, lists: 0 };
      leaves.push(node);
      return node;
    }
    if (parentColumns) {next++;}
    const children = inner.map(build);
    const [first] = children;
    if (!first) {throw unsupported(`Column ${name} without fields`);}
    if (logicalType !== 'struct' && first.outside) {throw unsupported(`Column ${first.name}`);}
    const shape = { ...base, children, leaves: children.flatMap(({ leaves }) => leaves), height: first.height + 1 };
    if (/^(large_)?list(\.struct)?$/.test(logicalType) && children.length === 1) {
      return { ...shape, kind: 'list', type: { type: 'array', element: first.type, elementNullable: first.nullable }, lists: first.lists + 1 };
    }
    if (logicalType === 'map' && children.length === 1) {
      const [key, value] = first.children;
      if (key?.type !== 'string' || !value) {throw unsupported(`Map ${name} without text keys`);}
      return { ...shape, kind: 'map', type: { type: 'map', value: value.type, valueNullable: value.nullable }, lists: first.lists + 1 };
    }
    if (logicalType !== 'struct') {throw unsupported(`Column ${name} (${logicalType})`);}
    const isBlob = children[1]?.outside === true || decodeUtf8(metadata.get('hudi_type') ?? new Uint8Array()) === 'BLOB';
    if (isBlob && !sameType(structOf(children), storedBlob)) {throw unsupported(`Blob column ${name}`);}
    return { ...shape, kind: isBlob ? 'blob' : 'struct', type: isBlob ? 'blob' : structOf(children), lists: first.lists };
  };
  const nodes = below.get(-1)!.map(build);
  if (nodes.some(({ outside }) => outside)) {throw unsupported('A blob without its struct');}
  if (next !== columns) {throw unsupported(`A schema of ${next} columns in the ${columns} columns`);}
  return nodes;
}

function structOf(nodes: readonly Node[]): HudiStruct {
  return { type: 'struct', fields: nodes.map(({ name, type, nullable }) => ({ name, type, nullable })) };
}

/** A Protocol Buffers message. A repeated field keeps its last value. */
class Message {
  private readonly fields = new Map<number, number | Uint8Array>();
  private offset = 0;

  constructor(private readonly bytes: Uint8Array = new Uint8Array()) {
    while (this.offset < bytes.length) {
      const tag = this.varint();
      const value = this.varint();
      if (tag % 8 === 0) {this.fields.set(tag / 8, value); continue;}
      if (tag % 8 !== 2 || value > bytes.length - this.offset) {throw corrupt('A Lance encoding is damaged');}
      this.fields.set((tag - 2) / 8, bytes.subarray(this.offset, this.offset += value));
    }
  }

  private varint(): number {
    let value = 0;
    for (let shift = 0; shift < 70; shift += 7) {
      const byte = this.bytes[this.offset++];
      if (byte === undefined) {break;}
      value += (byte & 0x7f) * 2 ** shift;
      if (byte < 0x80) {return value;}
    }
    throw corrupt('A Lance encoding is truncated');
  }

  has(field: number): boolean {
    return this.fields.has(field);
  }

  number(field: number): number {
    const value = this.fields.get(field);
    return typeof value === 'number' ? value : 0;
  }

  bytesOf(field: number): Uint8Array | undefined {
    const value = this.fields.get(field);
    return typeof value === 'number' ? undefined : value;
  }

  message(field: number): Message {
    return new Message(this.bytesOf(field));
  }
}

/** Part of the file. */
interface Span {
  readonly start: number;
  readonly length: number;
}

interface Flat {
  readonly kind: 'flat';
  readonly bits: number;
  readonly span: Span;
}

/** Where each entry of a list or text column ends. Numbers from `missing` on mean null and end `missing` earlier. */
interface Ends {
  readonly ends: Flat;
  readonly missing: number;
  /** The last end. */
  readonly total: number;
}

/** Entry n lies between `ends[n]` and `ends[n + 1]`. */
interface Bounds {
  readonly ends: Float64Array;
  readonly nulls: Uint8Array | undefined;
}

/** How a page of a Lance 2.0 column is stored. */
type Encoding =
  | Flat
  | { readonly kind: 'null' }
  | { readonly kind: 'nullable'; readonly valid: Flat; readonly values: Encoding }
  | { readonly kind: 'vector'; readonly dimension: number; readonly items: Flat; readonly valid?: Flat }
  | Ends & { readonly kind: 'list' }
  | Ends & { readonly kind: 'binary'; readonly bytes: Span }
  | { readonly kind: 'dictionary'; readonly codes: Flat; readonly items: Encoding; readonly size: number }
  | { readonly kind: 'packed'; readonly span: Span };

/** The encoding of a page, or undefined for one that Hudi's writers do not use. */
function parseEncoding(encoding: Message, page: LancePageMetadata, depth = 0): Encoding | undefined {
  if (depth > 8) {return undefined;}
  const inner = (parent: Message, field: number) => parseEncoding(parent.message(field), page, depth + 1);
  const flat = (parent: Message, field: number, bits: number) => {
    const found = inner(parent, field);
    return found?.kind === 'flat' && found.bits === bits ? found : undefined;
  };
  const span = (buffer: Message): Span | undefined => {
    if (buffer.number(2) !== 0) {return undefined;}
    const range = page.buffers[buffer.number(1)];
    if (!range) {throw corrupt('A Lance page lacks a buffer');}
    return { start: Number(range.offset), length: Number(range.length) };
  };
  if (encoding.has(1)) {
    const body = encoding.message(1);
    const place = span(body.message(2));
    return place && !body.has(3) ? { kind: 'flat', bits: body.number(1), span: place } : undefined;
  }
  if (encoding.has(2)) {
    const body = encoding.message(2);
    if (body.has(3)) {return { kind: 'null' };}
    if (body.has(1)) {return inner(body.message(1), 1);}
    const valid = flat(body.message(2), 1, 1);
    const values = inner(body.message(2), 2);
    return valid && values ? { kind: 'nullable', valid, values } : undefined;
  }
  if (encoding.has(3)) {
    const body = encoding.message(3);
    const found = inner(body, 2);
    const [items, valid] = found?.kind === 'nullable' ? [found.values, found.valid] : [found];
    return items?.kind === 'flat' ? { kind: 'vector', dimension: body.number(1), items, ...(valid && { valid }) } : undefined;
  }
  if (encoding.has(4)) {
    const body = encoding.message(4);
    const ends = flat(body, 1, 64);
    return ends && { kind: 'list', ends, missing: body.number(2) || Infinity, total: body.number(3) };
  }
  if (encoding.has(6)) {
    const body = encoding.message(6);
    const ends = flat(body, 1, 64);
    const bytes = flat(body, 2, 8)?.span;
    return ends && bytes && { kind: 'binary', ends, missing: body.number(3) || Infinity, total: bytes.length, bytes };
  }
  if (encoding.has(7)) {
    const body = encoding.message(7);
    const codes = flat(body, 1, 8);
    const items = inner(body, 2);
    return codes && items && { kind: 'dictionary', codes, items, size: body.number(3) };
  }
  const place = encoding.has(9) ? span(encoding.message(9).message(2)) : undefined;
  return place && { kind: 'packed', span: place };
}

/** How many values a page of Lance 2.1 or later claims. Lists have more of them than rows. */
function claimedValues({ encoding, buffers }: LancePageMetadata): number {
  if (encoding.layout === 'legacy-array') {return 0;}
  const layout = new Message(encoding.layoutPayload);
  const constant = layout.message(2);
  // Levels that are not packed take two bytes each, and nothing else says how many there are.
  const levels = encoding.layout === 'constant' ? buffers.map(({ length }) => Number(length) / 2) : [];
  const small = layout.message(1);
  return Math.max(small.number(5), small.number(9), constant.number(9), constant.number(10), layout.message(3).number(5), ...levels);
}

/** Where a value is that Lance stores outside its column. */
class Outside {
  constructor(readonly position: number, readonly size: number) {}

  /** Lance 2.0 marks null with a position that no value has. */
  get missing(): boolean {
    return this.size === 0 && this.position !== 0;
  }
}

/** A value to read once its row is known. */
interface Pending {
  readonly value: Outside;
  set(bytes: Uint8Array): void;
}

interface Page {
  readonly page: LancePageMetadata;
  readonly index: number;
  readonly start: number;
  readonly end: number;
}

/** A page of a nested column: one item per value, or per null or empty parent. */
interface LevelPage {
  readonly items: LancePrimitiveLevelPage['items'];
  /** Position of the first item of each row. */
  readonly rows: Uint32Array;
  readonly lists: number;
  /** Definition level that marks null, and one that marks an empty list, for each field from the leaf up. */
  readonly nulls: readonly number[];
  readonly empties: readonly number[];
}

/** Lance numbers these levels from the leaf up and leaves out what a page has no use for. */
function readLayers({ layers, items, numRows }: LancePrimitiveLevelPage): LevelPage {
  const nulls: number[] = [];
  const empties: number[] = [];
  let level = 0;
  let lists = 0;
  for (const layer of layers) {
    nulls.push(layer === 3 || layer === 4 || layer === 6 ? ++level : -1);
    empties.push(layer === 5 || layer === 6 ? ++level : -1);
    if (layer === 2 || layer >= 4) {lists++;}
  }
  const starts: number[] = [];
  for (let index = 0; index < items.length; index++) {if (items[index]!.repetitionLevel === lists) {starts.push(index);}}
  if (BigInt(starts.length) !== numRows || (starts[0] ?? 0) !== 0) {throw corrupt('A Lance page has the wrong number of rows');}
  starts.push(items.length);
  return { items, rows: Uint32Array.from(starts), lists, nulls, empties };
}

/** Walks through the items of a nested column, row by row. */
class Cursor {
  private part = -1;
  private position = 0;
  private end = 0;
  private page!: LevelPage;

  constructor(private readonly parts: readonly { readonly page: LevelPage; readonly from: number; readonly to: number }[]) {}

  startRow(): void {
    while (this.position === this.end) {
      const part = this.parts[++this.part];
      if (!part) {throw corrupt('A nested Lance column has too few rows');}
      this.page = part.page;
      this.position = part.from;
      this.end = part.to;
    }
    if (this.repetition !== this.page.lists) {throw corrupt('Nested Lance columns do not line up');}
  }

  get repetition(): number {
    return this.position < this.end ? this.page.items[this.position]!.repetitionLevel : -1;
  }

  isNull(height: number): boolean {
    return this.item.definitionLevel !== 0 && this.item.definitionLevel === this.page.nulls[height];
  }

  isEmpty(height: number): boolean {
    return this.item.definitionLevel !== 0 && this.item.definitionLevel === this.page.empties[height];
  }

  next(): unknown {
    const { definitionLevel, value } = this.item;
    const missing = this.isNull(0);
    this.position++;
    if (missing) {return null;}
    if (definitionLevel !== 0 || value === undefined || value === null) {throw corrupt('Nested Lance columns do not line up');}
    return value;
  }

  skip(): void {
    this.position++;
  }

  private get item(): LevelPage['items'][number] {
    if (this.position >= this.end) {throw corrupt('Nested Lance columns do not line up');}
    return this.page.items[this.position]!;
  }
}

/** Reads ranges and remembers which errors came from the storage. The end of the file is read once. */
class Bytes {
  readonly size: number;
  readonly failures = new Set<unknown>();
  private tail: Promise<Uint8Array> | undefined;

  constructor(private readonly source: ByteSource) {
    this.size = source.size;
  }

  async read(start: number, end: number): Promise<Uint8Array> {
    if (!(start >= 0 && start <= end && end <= this.size)) {throw corrupt('A Lance file points outside itself');}
    if (start === end) {return new Uint8Array();}
    const tailStart = Math.max(0, this.size - tailBytes);
    try {
      if (start < tailStart) {return await this.source.read(start, end);}
      return (await (this.tail ??= this.source.read(tailStart, this.size))).subarray(start - tailStart, end - tailStart);
    } catch (error) {
      this.failures.add(error);
      throw error;
    }
  }

  /** Runs a step that reads untrusted data. Whatever it trips over is the file's fault, except for the storage's errors. */
  async guard<T>(step: () => Promise<T>): Promise<T> {
    try {
      return await step();
    } catch (error) {
      if (error instanceof HudiError || this.failures.has(error)) {throw error;}
      const code = error instanceof Error && 'lanceCode' in error ? error.lanceCode : undefined;
      const message = `Lance file: ${error instanceof Error ? error.message : String(error)}`;
      if (code === 'UNSUPPORTED_FEATURE' || code === 'UNSUPPORTED_VERSION') {
        throw new UnsupportedHudiFeatureError(message, { cause: error });
      }
      throw code === 'IO_FAILURE' ? new HudiError('IO_FAILURE', message, { cause: error }) : corrupt(message, error);
    }
  }
}

/** @internal An opened Lance file. */
export class LanceFile {
  /** What the file holds, taken from its own schema. */
  readonly schema: HudiStruct;
  readonly rows: number;
  readonly groups: readonly RowGroupInfo[];
  private readonly nodes: ReadonlyMap<string, Node>;
  private readonly flat: boolean;
  /** Last decoded page of a column, since neighbouring row groups share it. */
  private readonly kept = new Map<number, { readonly index: number; readonly value: Promise<unknown> }>();

  private constructor(private readonly bytes: Bytes, private readonly reader: LanceFileReader, private readonly location?: string) {
    this.flat = reader.version.minor === 0;
    const nodes = buildNodes(reader.schema.fields, reader.footer.numColumns, this.flat);
    this.nodes = new Map(nodes.map((node) => [node.name, node]));
    this.schema = structOf(nodes);
    this.rows = this.entries(Number(reader.numRows));
    const step = Math.min(groupRows, Math.max(1, Math.floor(groupBytes * this.rows / bytes.size)));
    this.groups = generate(Math.ceil(this.rows / step), (index) => (
      { index, start: index * step, rows: Math.min(step, this.rows - index * step) }
    ));
  }

  /**
   * With a `location`, the file's own URI, blobs stored in the file come back as references into it, the way Spark
   * returns them by default. Without one their bytes are read.
   */
  static async open(source: ByteSource, location?: string): Promise<LanceFile> {
    const { openLanceFile } = await loadLance();
    const bytes = new Bytes(source);
    return bytes.guard(async () => {
      const reader = await openLanceFile({
        size: BigInt(source.size),
        read: (offset, length) => bytes.read(Number(offset), Number(offset) + length),
      }, { maxMaterializedPageRows: Math.min(maxEntries, source.size * 8 + spareEntries) });
      return new LanceFile(bytes, reader, location);
    });
  }

  /** A value of the schema's metadata. */
  property(key: string): string | undefined {
    const value = this.reader.schema.metadata.get(key);
    return value && decodeUtf8(value);
  }

  /** Lance files say nothing about the values in them. */
  ranges(): RangeOf {
    return () => undefined;
  }

  summary(): undefined {
    return undefined;
  }

  /** Reads the wanted columns of one row group. Columns the file does not have get their default. */
  async readGroup(group: RowGroupInfo, wanted: readonly HudiField[], signal?: AbortSignal): Promise<ColumnVector[]> {
    signal?.throwIfAborted();
    const nodes = wanted.map((field) => {
      const stored = storedField(this.schema, field);
      return stored && this.nodes.get(stored.name);
    });
    const vectors = new Map<Node, ColumnVector>();
    await this.bytes.guard(() => Promise.all([...new Set(nodes)].map(async (node) => {
      if (node) {vectors.set(node, await this.readColumn(node, group.start, group.start + group.rows));}
    })));
    signal?.throwIfAborted();
    return wanted.map((field, index) => {
      const node = nodes[index];
      if (!node) {return constantVector(defaultValue(field.default, field.type), group.rows);}
      const convert = requireConverter(node.type, field.type, field.name);
      return mapPresent(mapPresent(vectors.get(node)!, millisOf(node.type, field.type)), convert);
    });
  }

  private async readColumn(node: Node, start: number, end: number): Promise<ColumnVector> {
    const pending: Pending[] = [];
    const values = this.flat || node.kind === 'leaf' ? await this.read(node, start, end, this.rows, pending)
      : await this.assemble(node, start, end, pending);
    await this.fetch(pending);
    return values;
  }

  /** Refuses counts that a file of this size cannot hold, before anything is allocated for them. */
  private entries(count: number, limit = Infinity): number {
    const { size } = this.bytes;
    if (!(count >= 0 && count <= size * 8 + spareEntries)) {throw corrupt(`A Lance file of ${size} bytes claims ${count} values`);}
    if (count > limit) {throw unsupported(`A batch of ${count} values`);}
    return count;
  }

  /** The pages with entries `start` to `end` of a column that has `total` entries. */
  private async pages(column: number, start: number, end: number, total: number): Promise<Page[]> {
    const { pages } = await this.reader.readColumn(column);
    let next = 0;
    const all = pages.map((page, index) => ({ page, index, start: next, end: next += Number(page.numRows) }));
    if (next !== total) {throw corrupt(`A Lance column has ${next} entries instead of ${total}`);}
    return all.filter((page) => page.start < end && page.end > start);
  }

  private keep<T>(column: number, { index, end: pageEnd }: Page, end: number, decode: () => Promise<T>): Promise<T> {
    const known = this.kept.get(column);
    const value = known?.index === index ? known.value as Promise<T> : decode();
    if (pageEnd > end) {this.kept.set(column, { index, value });} else {this.kept.delete(column);}
    return value;
  }

  /** Entries `start` to `end` of a Lance 2.0 field, or of a leaf without parents in later versions. */
  private async read(node: Node, start: number, end: number, total: number, pending: Pending[]): Promise<ColumnVector> {
    const { kind, children } = node;
    if (start === end) {return [];}
    this.entries(end - start, maxEntries);
    if (kind === 'struct' || kind === 'blob') {
      const columns = await Promise.all(children.map((child) => this.read(child, start, end, total, pending)));
      return generate(end - start, (row) => {
        const value: Record<string, unknown> = {};
        for (let index = 0; index < children.length; index++) {value[children[index]!.name] = columns[index]![row];}
        return kind === 'blob' ? this.blob(value, pending) : value;
      });
    }
    if (kind === 'leaf') {
      const parts = await Promise.all((await this.pages(node.column, start, end, total)).map((page) => {
        return this.readPage(node, page, Math.max(start, page.start), Math.min(end, page.end));
      }));
      return join(parts);
    }
    return this.readLists(node, start, end, total, pending);
  }

  private async readLists(node: Node, start: number, end: number, total: number, pending: Pending[]): Promise<unknown[]> {
    const { name, column, kind, children } = node;
    let items = 0;
    const parts: Promise<Bounds & { readonly base: number }>[] = [];
    for (const page of await this.pages(column, 0, total, total)) {
      const encoding = parseEncoding(new Message(page.page.encoding.layoutPayload), page.page);
      if (encoding?.kind !== 'list') {throw unsupported(`The encoding of list ${name}`);}
      const from = Math.max(start, page.start);
      const to = Math.min(end, page.end);
      const base = items;
      if (from < to) {parts.push(this.readEnds(encoding, from - page.start, to - page.start).then((ends) => ({ base, ...ends })));}
      items += encoding.total;
    }
    const lists = await Promise.all(parts);
    const [first] = lists;
    const last = lists.at(-1);
    if (!first || !last) {return [];}
    const offset = first.base + first.ends[0]!;
    const values = await this.read(children[0]!, offset, last.base + last.ends.at(-1)!, items, pending);
    const result: unknown[] = [];
    for (const { base, ends, nulls } of lists) {
      for (let row = 0; row + 1 < ends.length; row++) {
        const from = base + ends[row]! - offset;
        const to = base + ends[row + 1]! - offset;
        const list = nulls?.[row] ? null : Array.prototype.slice.call(values, from, to);
        result.push(list && kind === 'map' ? toMap(children[0]!, list) : list);
      }
    }
    return result;
  }

  private async readPage(node: Node, page: Page, start: number, end: number): Promise<ColumnVector> {
    const leaf = node.leaf!;
    const { layout, layoutPayload } = page.page.encoding;
    const known = leaf.view || leaf.type === 'string' || leaf.type === 'binary';
    const encoding = known && layout === 'legacy-array' ? parseEncoding(new Message(layoutPayload), page.page) : undefined;
    if (encoding) {
      const values = await this.decode(leaf, encoding, start - page.start, end - page.start);
      return mapPresent(values, leaf.read);
    }
    if (node.outside) {throw unsupported(`The encoding of column ${node.name}`);}
    const whole = await this.keep(node.column, page, end, async () => {
      const { reader } = this;
      this.entries(Math.max(page.end - page.start, claimedValues(page.page)), maxEntries);
      const vector = typeof leaf.type === 'object' && leaf.type.type === 'vector' ? leaf.type : undefined;
      const values: ColumnVector = vector
        ? await reader.decodeFixedSizeListPage(node.column, page.index, page.page, node.logicalType)
        : await reader.decodePrimitivePage(node.column, page.index, page.page, node.logicalType);
      if (values.length !== page.end - page.start) {throw corrupt(`A page of column ${node.name} has the wrong number of values`);}
      return mapPresent(values, vector ? (value) => vectorOf(value, vector) : leaf.read);
    });
    return Array.prototype.slice.call(whole, start - page.start, end - page.start);
  }

  /** Reads entries `start` to `end` of a page without the rest of it. */
  private async decode(leaf: Leaf, encoding: Encoding, start: number, end: number): Promise<ColumnVector> {
    const count = end - start;
    switch (encoding.kind) {
      case 'null': return constantVector(null, count);
      case 'nullable': {
        const [valid, values] = await Promise.all([
          this.readBits(encoding.valid, start, end), this.decode(leaf, encoding.values, start, end),
        ]);
        const shift = start % 8;
        return generate(count, (index) => {
          if (!hasBit(valid, index + shift)) {return null;}
          const value = values[index];
          if (value === undefined) {throw corrupt('A vector has missing elements');}
          return value;
        });
      }
      case 'flat': {
        if (!leaf.view || encoding.bits !== leaf.bits) {break;}
        if (encoding.bits > 1) {return leaf.view(await this.readFlat(encoding, start, end), count);}
        const shift = start % 8;
        return (leaf.view(await this.readBits(encoding, start, end), shift + count) as boolean[]).slice(shift);
      }
      case 'vector': {
        const { dimension, items, valid } = encoding;
        if (!leaf.view || dimension * items.bits !== leaf.bits) {break;}
        const values = leaf.view(await this.readFlat({ ...items, bits: leaf.bits }, start, end), count);
        if (!valid) {return values;}
        const bits = await this.readBits(valid, start * dimension, end * dimension);
        const shift = start * dimension % 8;
        return generate(count, (row) => {
          for (let index = row * dimension; index < (row + 1) * dimension; index++) {
            if (!hasBit(bits, index + shift)) {return undefined;}
          }
          return values[row];
        });
      }
      case 'binary': {
        if (leaf.type !== 'string' && leaf.type !== 'binary') {break;}
        const text = leaf.type === 'string';
        const { ends, nulls } = await this.readEnds(encoding, start, end);
        const offset = ends[0]!;
        const bytes = await this.readSpan(encoding.bytes, offset, ends[count]!);
        return generate(count, (index) => {
          if (nulls?.[index]) {return null;}
          const from = ends[index]! - offset;
          const to = ends[index + 1]! - offset;
          return text ? decodeUtf8(bytes, from, to) : bytes.subarray(from, to);
        });
      }
      case 'dictionary': {
        const [codes, items] = await Promise.all([
          this.readFlat(encoding.codes, start, end), this.decode(leaf, encoding.items, 0, this.entries(encoding.size)),
        ]);
        return generate(count, (index) => {
          const code = codes[index]!;
          if (code > items.length) {throw corrupt('A Lance dictionary lacks an entry');}
          return code === 0 ? null : items[code - 1];
        });
      }
      case 'packed': {
        if (leaf.type !== 'binary') {break;}
        const words = readLongs(await this.readSpan(encoding.span, start * 16, end * 16));
        return generate(count, (index) => new Outside(words[index * 2]!, words[index * 2 + 1]!));
      }
      default:
    }
    throw corrupt('A Lance page does not fit the type of its column');
  }

  private readSpan(span: Span, start: number, end: number): Promise<Uint8Array> {
    if (end > span.length) {throw corrupt('A Lance page is shorter than its entries');}
    return this.bytes.read(span.start + start, span.start + end);
  }

  private readFlat({ bits, span }: Flat, start: number, end: number): Promise<Uint8Array> {
    return this.readSpan(span, start * bits / 8, end * bits / 8);
  }

  /** The bytes around bits `start` to `end`. The first wanted bit is at `start % 8`. */
  private readBits({ span }: Flat, start: number, end: number): Promise<Uint8Array> {
    return this.readSpan(span, Math.floor(start / 8), Math.ceil(end / 8));
  }

  private async readEnds({ ends: flat, missing, total }: Ends, start: number, end: number): Promise<Bounds> {
    const before = start === 0 ? 0 : 1;
    const stored = readLongs(await this.readFlat(flat, start - before, end));
    const ends = new Float64Array(end - start + 1);
    let nulls: Uint8Array | undefined;
    let last = 0;
    for (let index = 0; index < stored.length; index++) {
      let value = stored[index]!;
      const entry = index - before;
      if (value >= missing) {
        value -= missing;
        if (entry >= 0) {(nulls ??= new Uint8Array(end - start))[entry] = 1;}
      }
      if (value < last || value > total) {throw corrupt('The offsets of a Lance page are out of order');}
      last = ends[entry + 1] = value;
    }
    return { ends, nulls };
  }

  /** Rows of a nested field in Lance 2.1 and later, put together from the levels of its leaves. */
  private async assemble(node: Node, start: number, end: number, pending: Pending[]): Promise<unknown[]> {
    const cursors = new Map(await Promise.all(node.leaves.map(async (leaf): Promise<[Node, Cursor]> => {
      const pages = await this.pages(leaf.column, start, end, this.rows);
      return [leaf, new Cursor(await Promise.all(pages.map(async (page) => {
        const levels = await this.keep(leaf.column, page, end, () => this.readLevels(leaf, page));
        return {
          page: levels,
          from: levels.rows[Math.max(start, page.start) - page.start]!,
          to: levels.rows[Math.min(end, page.end) - page.start]!,
        };
      })))];
    })));
    const build = (current: Node): (() => unknown) => {
      const { kind, children, height, lists, leaf } = current;
      const below = current.leaves.map((each) => cursors.get(each)!);
      const first = below[0]!;
      if (leaf) {
        return () => {
          const value = first.next();
          return value === null ? null : leaf.read(value);
        };
      }
      const parts = children.map((child) => ({ name: child.name, read: build(child) }));
      const skip = (value: unknown) => {
        for (const cursor of below) {cursor.skip();}
        return value;
      };
      if (kind === 'list' || kind === 'map') {
        const { read } = parts[0]!;
        return () => {
          if (first.isNull(height)) {return skip(null);}
          const items: unknown[] = [];
          if (first.isEmpty(height)) {skip(null);} else {
            do {items.push(read());} while (first.repetition === lists - 1);
          }
          return kind === 'map' ? toMap(children[0]!, items) : items;
        };
      }
      return () => {
        if (first.isNull(height)) {return skip(null);}
        const value: Record<string, unknown> = {};
        for (const { name, read } of parts) {value[name] = read();}
        return kind === 'blob' ? this.blob(value, pending) : value;
      };
    };
    const read = build(node);
    const all = [...cursors.values()];
    return generate(end - start, () => {
      for (const cursor of all) {cursor.startRow();}
      return read();
    });
  }

  private async readLevels({ name, column, logicalType, outside }: Node, { page, index, start, end }: Page): Promise<LevelPage> {
    this.entries(Math.max(end - start, claimedValues(page)), maxNestedEntries);
    if (!outside) {return readLayers(await this.reader.decodePrimitiveColumnLevelsPage(column, index, page, logicalType));}
    const blob = new Message(page.encoding.layoutPayload).message(4);
    const inner = blob.bytesOf(1);
    const layers = blob.bytesOf(2);
    // Positions inside a list do not say where the lists begin.
    if (page.encoding.layout !== 'blob' || !inner || !layers || layers.some((layer) => layer !== 1 && layer !== 3)) {
      throw unsupported(`The encoding of column ${name}`);
    }
    const encoding = { ...page.encoding, layout: 'mini-block' as const, layoutPayload: inner };
    const places = { ...page, encoding };
    this.entries(claimedValues(places), maxNestedEntries);
    const number = { logicalType: 'uint64', nullable: false };
    const values = await this.reader.decodePackedStructPage(column, index, places, [
      { name: 'position', ...number }, { name: 'size', ...number },
    ]);
    return readLayers({
      numRows: page.numRows, layers: [...layers] as (1 | 3)[],
      items: values.map((value) => {
        const position = Number(value?.position);
        const size = Number(value?.size);
        // An absent value keeps its definition level in the upper half of the position's lower 32 bits.
        const definitionLevel = size === 0 && position !== 0 ? position / 65536 : 0;
        return { repetitionLevel: 0, definitionLevel, value: new Outside(position, size) as never };
      }),
    });
  }

  /** Reads what Lance stores outside its columns, in ranges that join neighbours. */
  private async fetch(pending: Pending[]): Promise<void> {
    let total = 0;
    const ranges: { readonly start: number; end: number; readonly parts: Pending[] }[] = [];
    for (const part of pending.sort((left, right) => left.value.position - right.value.position)) {
      const { position, size } = part.value;
      const last = ranges.at(-1);
      if (last && position >= last.end && position - last.end <= 4096 && position + size - last.start <= groupBytes / 4) {
        last.parts.push(part);
        last.end = position + size;
      } else {ranges.push({ start: position, end: position + size, parts: [part] });}
      total += size;
    }
    if (total > this.bytes.size) {throw corrupt('The blobs of a Lance file overlap');}
    await mapParallel(ranges, 8, async ({ start, end, parts }) => {
      const bytes = await this.bytes.read(start, end);
      for (const { value: { position, size }, set } of parts) {
        set(new Uint8Array(bytes.buffer, bytes.byteOffset + position - start, size));
      }
    });
  }

  /** Hudi's form of a blob. Lance 2.0 has no null structs, so one whose fields are all null stands for them. */
  private blob({ type, data, reference }: Record<string, unknown>, pending: Pending[]): unknown {
    const target = isEmptyStruct(reference) ? null : reference;
    const value = data instanceof Outside ? data : undefined;
    if (type === null && target === null && (data === null || value?.missing)) {return null;}
    if (type !== 'INLINE' && type !== 'OUT_OF_LINE') {throw corrupt(`A blob has the type ${String(type)}`);}
    const result = { type, data: value ? null : data, reference: target };
    if (!value || type === 'OUT_OF_LINE') {return result;}
    const { position, size } = value;
    if (position + size > this.bytes.size) {throw corrupt('A blob lies outside its Lance file');}
    if (this.location !== undefined) {
      return { ...result, reference: { external_path: this.location, offset: BigInt(position), length: BigInt(size), managed: true } };
    }
    if (!value.missing) {pending.push({ value, set: (bytes) => {result.data = bytes;} });}
    return result;
  }
}

/**
 * Hudi stores all timestamps as microseconds in Lance files, whatever the table's schema says. The usual conversion takes
 * such a pair of types for a mislabelled column and keeps its numbers.
 */
function millisOf(from: HudiType, to: HudiType): Convert {
  if (typeof from === 'string' || typeof to === 'string') {
    const micros = from === 'timestamp' || from === 'timestamp_ntz';
    return micros && (to === 'timestamp_millis' || to === 'timestamp_ntz_millis') ? thousandth : same;
  }
  if (from.type === 'array' && to.type === 'array') {
    const convert = millisOf(from.element, to.element);
    return convert === same ? same : (value) => mapPresent(value as unknown[], convert);
  }
  if (from.type === 'map' && to.type === 'map') {
    const convert = millisOf(from.value, to.value);
    return convert === same ? same : (value) => {
      return new Map([...value as Map<string, unknown>].map(([key, item]) => [key, present(item, convert)]));
    };
  }
  if (from.type !== 'struct' || to.type !== 'struct') {return same;}
  const steps = to.fields.flatMap((field) => {
    const stored = storedField(from, field);
    const convert = stored ? millisOf(stored.type, field.type) : same;
    return stored && convert !== same ? [{ name: stored.name, convert }] : [];
  });
  return steps.length === 0 ? same : (value) => {
    const result = { ...value as Record<string, unknown> };
    for (const { name, convert } of steps) {result[name] = present(result[name], convert);}
    return result;
  };
}

function present(value: unknown, convert: Convert): unknown {
  return value === null || value === undefined ? null : convert(value);
}

function mapPresent(values: ColumnVector, convert: Convert): ColumnVector {
  return convert === same ? values : generate(values.length, (index) => present(values[index], convert));
}

function toMap({ children: [key, value] }: Node, entries: readonly unknown[]): Map<string, unknown> {
  return new Map((entries as Record<string, unknown>[]).map((entry) => [entry[key!.name] as string, entry[value!.name]]));
}

/** Unsigned numbers of 64 bits. Those of 2^53 and more lose their last digits, and lie outside any file anyway. */
function readLongs(bytes: Uint8Array): Float64Array {
  const words = numbers('long', 4, Uint32Array).view!(bytes, bytes.length >> 2);
  const result = new Float64Array(words.length >> 1);
  for (let index = 0; index < result.length; index++) {
    result[index] = (words[index * 2] as number) + (words[index * 2 + 1] as number) * 2 ** 32;
  }
  return result;
}

function join(parts: readonly ColumnVector[]): ColumnVector {
  const [first = []] = parts;
  if (parts.length < 2) {return first;}
  const result: unknown[] = [];
  for (const part of parts) {for (let index = 0; index < part.length; index++) {result.push(part[index]);}}
  return result;
}

function isEmptyStruct(value: unknown): boolean {
  return value === null || Object.values(value as object).every((part) => part === null);
}
