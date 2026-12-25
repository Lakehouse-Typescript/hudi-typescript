import { BinaryReader } from './avro-binary.js';
import { corrupt, UnsupportedHudiFeatureError } from './errors.js';
import type { ByteSource } from './parquet-read.js';
import { parseAvroSchema } from './schema.js';
import type { HudiStruct } from './schema.js';
import { decodeUnscaled } from './values.js';

const magic = [0x23, 0x48, 0x55, 0x44, 0x49, 0x23] as const; // #HUDI#

/** @internal */
export const blockKinds = ['command', 'delete', 'corrupt', 'avro', 'hfile', 'parquet', 'cdc'] as const;
/** @internal */
export type BlockKind = (typeof blockKinds)[number];

/** @internal Positions of the entries in a block's header. */
export const Header = {
  instantTime: 0, targetInstantTime: 1, schema: 2, commandType: 3, compactedBlockTimes: 4, recordPositions: 5,
  blockIdentifier: 6, isPartial: 7, positionsBaseInstant: 8,
} as const;

/** @internal One block of a log file. Its content stays unread until asked for. */
export interface LogBlock {
  readonly kind: BlockKind;
  readonly header: ReadonlyMap<number, string>;
  /** Where the block starts, and where its content is. */
  readonly offset: number;
  readonly contentOffset: number;
  readonly contentLength: number;
  content(): Promise<Uint8Array>;
}

const windowBytes = 64 << 10;

/** Serves short reads from a window, so walking the blocks of a big file takes few requests. */
class LogWindow {
  private start = 0;
  private bytes: Uint8Array = new Uint8Array();

  constructor(private readonly source: ByteSource) {}

  get size(): number {return this.source.size;}

  async at(offset: number, length: number): Promise<Uint8Array> {
    if (offset < this.start || offset + length > this.start + this.bytes.length) {
      this.bytes = await this.source.read(offset, Math.min(this.size, offset + Math.max(length, windowBytes)));
      this.start = offset;
    }
    const from = offset - this.start;
    if (from + length > this.bytes.length) {throw corrupt('Unexpected end of a log file');}
    return this.bytes.subarray(from, from + length);
  }

  read(start: number, end: number): Promise<Uint8Array> {return this.source.read(start, end);}
}

function hasMagic(bytes: Uint8Array, offset = 0): boolean {
  return magic.every((byte, index) => bytes[offset + index] === byte);
}

function readLength(bytes: Uint8Array): number {
  const value = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength).getBigInt64(0);
  return value < 0n || value > BigInt(Number.MAX_SAFE_INTEGER) ? -1 : Number(value);
}

/** A block is whole when its length is repeated at its end and another block, or nothing, follows. */
async function isWhole(window: LogWindow, start: number, length: number): Promise<boolean> {
  const end = start + length;
  if (length < 8 || end > window.size) {return false;}
  if (readLength(await window.at(end - 8, 8)) !== length + magic.length) {return false;}
  if (window.size - end < magic.length) {return true;}
  return hasMagic(await window.at(end, magic.length));
}

async function nextMagic(window: LogWindow, from: number): Promise<number> {
  for (let offset = from; offset + magic.length <= window.size; offset += windowBytes - magic.length + 1) {
    const bytes = await window.at(offset, Math.min(windowBytes, window.size - offset));
    for (let index = 0; index + magic.length <= bytes.length; index++) {
      if (bytes[index] === magic[0] && hasMagic(bytes, index)) {return offset + index;}
    }
  }
  return window.size;
}

async function readHeader(window: LogWindow, start: number): Promise<{ header: Map<number, string>; end: number }> {
  const header = new Map<number, string>();
  let position = start + 4;
  const count = new BinaryReader(await window.at(start, 4)).int32();
  if (count < 0 || count > 64) {throw corrupt('A log block has an invalid header');}
  for (let index = 0; index < count; index++) {
    const entry = new BinaryReader(await window.at(position, 8));
    const key = entry.int32();
    const length = entry.int32();
    if (length < 0) {throw corrupt('A log block has an invalid header');}
    header.set(key, new BinaryReader(await window.at(position + 8, length)).text(length));
    position += 8 + length;
  }
  return { header, end: position };
}

/** @internal Walks the blocks of a log file. Broken blocks come back with the kind `corrupt`. */
export async function* readLogBlocks(source: ByteSource): AsyncGenerator<LogBlock, void, undefined> {
  const window = new LogWindow(source);
  let offset = 0;
  while (offset + magic.length <= source.size) {
    if (!hasMagic(await window.at(offset, magic.length))) {throw corrupt(`A log file has no block at byte ${offset}`);}
    const start = offset + magic.length + 8;
    const length = start <= source.size ? readLength(await window.at(offset + magic.length, 8)) : -1;
    if (length < 0 || !await isWhole(window, start, length)) {
      const next = await nextMagic(window, Math.min(start, source.size));
      yield { kind: 'corrupt', header: new Map(), offset, contentOffset: start, contentLength: 0, content: async () => new Uint8Array() };
      offset = next;
      continue;
    }
    const head = new BinaryReader(await window.at(start, 8));
    const version = head.int32();
    const kind = blockKinds[head.int32()];
    if (version !== 1 || !kind) {throw new UnsupportedHudiFeatureError(`A log file has a block of unknown version ${version} or type`);}
    const { header, end } = await readHeader(window, start + 8);
    const contentLength = readLength(await window.at(end, 8));
    const contentOffset = end + 8;
    if (contentLength < 0 || contentOffset + contentLength > start + length) {throw corrupt('A log block has an invalid content length');}
    yield { kind, header, offset, contentOffset, contentLength, content: () => window.read(contentOffset, contentOffset + contentLength) };
    offset = start + length;
  }
}

/** @internal The Avro schema a block's rows were written with. */
export function blockSchema(block: LogBlock): HudiStruct {
  const text = block.header.get(Header.schema);
  if (!text) {throw corrupt('A log block has no schema');}
  return cachedSchema(text);
}

const schemas = new Map<string, HudiStruct>();

/** @internal Parses a schema once. Log files and commits repeat theirs many times. */
export function cachedSchema(text: string): HudiStruct {
  const known = schemas.get(text);
  if (known) {return known;}
  const schema = parseAvroSchema(text);
  if (schemas.size >= 256) {schemas.clear();}
  schemas.set(text, schema);
  return schema;
}

/** @internal Decodes the rows of an Avro or change-data block. */
export function decodeAvroRows<Row>(content: Uint8Array, decode: (reader: BinaryReader) => Row): Row[] {
  const reader = new BinaryReader(content);
  const version = reader.int32();
  if (version < 1 || version > 3) {throw new UnsupportedHudiFeatureError(`Unknown Avro log block version ${version}`);}
  const count = reader.int32();
  if (count < 0 || count > content.length) {throw corrupt('An Avro log block has an invalid row count');}
  const rows: Row[] = Array(count);
  const total = reader.end;
  for (let index = 0; index < count; index++) {
    const length = reader.int32();
    const next = reader.position + length;
    if (length < 0 || next > total) {throw corrupt('An Avro log block has an invalid row length');}
    reader.end = next;
    rows[index] = decode(reader);
    reader.end = total;
    reader.position = next;
  }
  return rows;
}

/** @internal An ordering value of a delete, with the type it was stored as. */
export interface StoredOrdering {
  readonly type: OrderingKind;
  readonly value: unknown;
}

const orderingKinds = [
  'null', 'boolean', 'int', 'long', 'float', 'double', 'binary', 'string', 'date', 'decimal', 'time_micros', 'timestamp',
] as const;
/** @internal */
export type OrderingKind = (typeof orderingKinds)[number] | 'array';

/** @internal */
export interface DeleteEntry {
  readonly key: string;
  readonly partition: string | null;
  readonly ordering: StoredOrdering | undefined;
}

function readOrdering(reader: BinaryReader, nested: boolean): StoredOrdering | undefined {
  const branch = reader.int();
  if (branch === orderingKinds.length) {
    if (nested) {return { type: 'date', value: reader.int() };}
    const values: unknown[] = [];
    if (reader.int() === 0) {return { type: 'array', value: values };}
    for (;;) {
      let count = reader.int();
      if (count === 0) {break;}
      if (count < 0) {count = -count; reader.skipVarint();}
      for (let index = 0; index < count; index++) {values.push(readOrdering(reader, true));}
    }
    return { type: 'array', value: values };
  }
  const type = orderingKinds[branch];
  switch (type) {
    case 'null': return undefined;
    case 'boolean': return { type, value: reader.byte() !== 0 };
    case 'int': case 'date': return { type, value: reader.int() };
    case 'long': case 'timestamp': case 'time_micros': return { type, value: reader.long() };
    case 'float': return { type, value: reader.float() };
    case 'double': return { type, value: reader.double() };
    case 'string': return { type, value: reader.string() };
    case 'binary': return { type, value: reader.raw(reader.int()) };
    case 'decimal': return { type, value: decodeUnscaled(reader.raw(reader.int())) };
    default: throw corrupt('A delete block has an unknown ordering value');
  }
}

/** @internal Scale of the decimals in delete blocks. */
export const deleteDecimalScale = 15;

/** @internal Decodes the keys of a delete block. */
export function decodeDeletes(content: Uint8Array): DeleteEntry[] {
  const head = new BinaryReader(content);
  const version = head.int32();
  const length = head.int32();
  if (version < 3) {throw new UnsupportedHudiFeatureError(`Delete blocks of version ${version} come from Hudi 0.12 and earlier`);}
  if (length < 0 || length > content.length - 8) {throw corrupt('A delete block has an invalid length');}
  const reader = new BinaryReader(content, 8, 8 + length);
  const text = (): string | null => reader.int() === 0 ? null : reader.string();
  const entries: DeleteEntry[] = [];
  for (;;) {
    let count = reader.int();
    if (count === 0) {return entries;}
    if (count < 0) {count = -count; reader.skipVarint();}
    for (let index = 0; index < count; index++) {
      const key = text();
      const partition = text();
      entries.push({ key: key ?? '', partition, ordering: readOrdering(reader, false) });
    }
  }
}
