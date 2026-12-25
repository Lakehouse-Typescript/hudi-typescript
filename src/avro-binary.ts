import { corrupt, HudiError, invalid } from './errors.js';
import { describeType, storedField, vectorBytes } from './schema.js';
import type { HudiField, HudiStruct, HudiType } from './schema.js';
import { decodeUtf8, encodeUtf8 } from './text.js';
import { decodeUnscaled, defaultValue, encodeUnscaled, encodeUnscaledMinimal, requireConverter, same } from './values.js';

/** @internal Reads Avro binary and big-endian Java `DataInput` values from one buffer. */
export class BinaryReader {
  private readonly view: DataView;

  constructor(readonly bytes: Uint8Array, public position = 0, public end = bytes.length) {
    this.view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  }

  need(length: number): number {
    const start = this.position;
    if (length < 0 || start + length > this.end) {throw corrupt('Unexpected end of data');}
    this.position = start + length;
    return start;
  }

  byte(): number {return this.bytes[this.need(1)] as number;}

  int32(): number {return this.view.getInt32(this.need(4));}

  int64(): bigint {return this.view.getBigInt64(this.need(8));}

  float(): number {return this.view.getFloat32(this.need(4), true);}

  double(): number {return this.view.getFloat64(this.need(8), true);}

  /** A zigzag varint that has to fit a safe integer: lengths, counts and int values. */
  int(): number {
    let shift = 1;
    let value = 0;
    for (let index = 0; index < 8; index++) {
      const byte = this.byte();
      value += (byte & 127) * shift;
      if (byte < 128) {return value % 2 === 0 ? value / 2 : -(value + 1) / 2;}
      shift *= 128;
    }
    throw corrupt('An Avro integer is out of range');
  }

  long(): bigint {
    const start = this.position;
    let shift = 1;
    let value = 0;
    for (let index = 0; index < 7; index++) {
      const byte = this.byte();
      value += (byte & 127) * shift;
      if (byte < 128) {return BigInt(value % 2 === 0 ? value / 2 : -(value + 1) / 2);}
      shift *= 128;
    }
    this.position = start;
    let wide = 0n;
    for (let bits = 0n; bits < 70n; bits += 7n) {
      const byte = this.byte();
      wide |= BigInt(byte & 127) << bits;
      if (byte < 128) {
        wide = BigInt.asUintN(64, wide);
        return (wide & 1n) === 0n ? wide >> 1n : -(wide >> 1n) - 1n;
      }
    }
    throw corrupt('An Avro long is out of range');
  }

  skipVarint(): void {
    for (let index = 0; index < 10; index++) {if (this.byte() < 128) {return;}}
    throw corrupt('An Avro integer is out of range');
  }

  raw(length: number): Uint8Array {
    const start = this.need(length);
    return this.bytes.subarray(start, start + length);
  }

  string(): string {
    const length = this.int();
    const start = this.need(length);
    return decodeUtf8(this.bytes, start, start + length);
  }

  text(length: number): string {
    const start = this.need(length);
    return decodeUtf8(this.bytes, start, start + length);
  }
}

/** @internal A growing buffer for Avro binary and big-endian Java `DataOutput` values. */
export class BinaryWriter {
  private bytes: Uint8Array;
  private view: DataView;
  length = 0;

  constructor(capacity = 1024) {
    this.bytes = new Uint8Array(capacity);
    this.view = new DataView(this.bytes.buffer);
  }

  private grow(length: number): number {
    const start = this.length;
    const end = start + length;
    if (end > this.bytes.length) {
      const next = new Uint8Array(Math.max(end, this.bytes.length * 2));
      next.set(this.bytes.subarray(0, start));
      this.bytes = next;
      this.view = new DataView(next.buffer);
    }
    this.length = end;
    return start;
  }

  byte(value: number): void {this.bytes[this.grow(1)] = value;}

  int32(value: number): void {this.view.setInt32(this.grow(4), value);}

  setInt32(offset: number, value: number): void {this.view.setInt32(offset, value);}

  int64(value: bigint): void {this.view.setBigInt64(this.grow(8), value);}

  float(value: number): void {this.view.setFloat32(this.grow(4), value, true);}

  double(value: number): void {this.view.setFloat64(this.grow(8), value, true);}

  int(value: number): void {
    let rest = value >= 0 ? value * 2 : -value * 2 - 1;
    while (rest >= 128) {
      this.byte(rest % 128 + 128);
      rest = Math.floor(rest / 128);
    }
    this.byte(rest);
  }

  long(value: bigint): void {
    if (value > -0x8000000000000n && value < 0x8000000000000n) {this.int(Number(value)); return;}
    let rest = BigInt.asUintN(64, value << 1n ^ value >> 63n);
    while (rest >= 128n) {
      this.byte(Number(rest & 127n) | 128);
      rest >>= 7n;
    }
    this.byte(Number(rest));
  }

  raw(value: Uint8Array): void {
    const start = this.grow(value.length);
    this.bytes.set(value, start);
  }

  string(value: string): void {
    const { length } = value;
    if (length < 64) {
      let ascii = true;
      for (let index = 0; index < length; index++) {if (value.charCodeAt(index) > 127) {ascii = false; break;}}
      if (ascii) {
        this.int(length);
        const start = this.grow(length);
        for (let index = 0; index < length; index++) {this.bytes[start + index] = value.charCodeAt(index);}
        return;
      }
    }
    const bytes = encodeUtf8(value);
    this.int(bytes.length);
    this.raw(bytes);
  }

  /** The written bytes. They stay valid until the next write. */
  view8(): Uint8Array {return this.bytes.subarray(0, this.length);}

  finish(): Uint8Array {return this.bytes.slice(0, this.length);}
}

type Read = (reader: BinaryReader) => unknown;
type Skip = (reader: BinaryReader) => void;
type Write = (writer: BinaryWriter, value: unknown) => void;

const maximumDepth = 128;

function checkDepth(depth: number): void {
  if (depth > maximumDepth) {throw new HudiError('UNSUPPORTED_FEATURE', `A schema nests deeper than ${maximumDepth} levels`);}
}

/** Reads the block counts that arrays and maps are split into. */
function blocks(reader: BinaryReader, item: () => void): void {
  for (;;) {
    let count = reader.int();
    if (count === 0) {return;}
    if (count < 0) {
      count = -count;
      reader.skipVarint();
    }
    if (count > reader.end - reader.position + 1 && count > 1 << 24) {throw corrupt('An Avro block has an invalid count');}
    for (let index = 0; index < count; index++) {item();}
  }
}

const variantFields = ['metadata', 'value'] as const;
const blobReference: HudiStruct = { type: 'struct', fields: [
  { name: 'external_path', type: 'string', nullable: false }, { name: 'offset', type: 'long', nullable: true },
  { name: 'length', type: 'long', nullable: true }, { name: 'managed', type: 'boolean', nullable: false },
] };
/** @internal The Avro record that stores a blob. */
export const blobStruct: HudiStruct = { type: 'struct', fields: [
  { name: 'type', type: { type: 'enum', symbols: ['INLINE', 'OUT_OF_LINE'] }, nullable: false },
  { name: 'data', type: 'binary', nullable: true }, { name: 'reference', type: blobReference, nullable: true },
] };

/** Avro puts the type of a default first in the union. */
function isNullLast(field: HudiField): boolean {
  return field.nullLast === true || field.default !== undefined;
}

function readBytes(reader: BinaryReader): Uint8Array {
  return reader.raw(reader.int());
}

function readerOf(type: HudiType, depth: number): Read {
  checkDepth(depth);
  if (typeof type === 'string') {
    switch (type) {
      case 'null': return () => null;
      case 'boolean': return (reader) => reader.byte() !== 0;
      case 'int': case 'date': case 'time_millis': return (reader) => reader.int();
      case 'float': return (reader) => reader.float();
      case 'double': return (reader) => reader.double();
      case 'string': case 'uuid': return (reader) => reader.string();
      case 'binary': return readBytes;
      case 'variant': return (reader) => {
        const metadata = readBytes(reader);
        return { metadata, value: readBytes(reader) };
      };
      case 'blob': return readerOf(blobStruct, depth + 1);
      default: return (reader) => reader.long();
    }
  }
  switch (type.type) {
    case 'decimal': {
      const { size } = type;
      return size === undefined
        ? (reader) => decodeUnscaled(readBytes(reader))
        : (reader) => decodeUnscaled(reader.raw(size));
    }
    case 'fixed': {const { size } = type; return (reader) => reader.raw(size);}
    case 'vector': {const size = vectorBytes(type); return (reader) => reader.raw(size);}
    case 'enum': {
      const { symbols } = type;
      return (reader) => {
        const symbol = symbols[reader.int()];
        if (symbol === undefined) {throw corrupt('An Avro enum value is out of range');}
        return symbol;
      };
    }
    case 'array': {
      const read = fieldReader(type.element, type.elementNullable, depth + 1, type.nullLast);
      return (reader) => {
        const result: unknown[] = [];
        blocks(reader, () => {result.push(read(reader));});
        return result;
      };
    }
    case 'map': {
      const read = fieldReader(type.value, type.valueNullable, depth + 1, type.nullLast);
      return (reader) => {
        const result = new Map<string, unknown>();
        blocks(reader, () => {const key = reader.string(); result.set(key, read(reader));});
        return result;
      };
    }
    case 'struct': {
      const names = type.fields.map(({ name }) => name);
      const reads = type.fields.map((field) => fieldReader(field.type, field.nullable, depth + 1, isNullLast(field)));
      return (reader) => {
        const result: Record<string, unknown> = {};
        for (let index = 0; index < reads.length; index++) {
          result[names[index] as string] = (reads[index] as Read)(reader);
        }
        return result;
      };
    }
  }
}

function fieldReader(type: HudiType, nullable: boolean, depth: number, nullLast = false): Read {
  const read = readerOf(type, depth);
  if (!nullable || type === 'null') {return read;}
  const present = nullLast ? 0 : 1;
  return (reader) => {
    const branch = reader.byte();
    if (branch === present * 2) {return read(reader);}
    if (branch === 2 - present * 2) {return null;}
    throw corrupt('An Avro union has an invalid branch');
  };
}

function skipperOf(type: HudiType, depth: number): Skip {
  checkDepth(depth);
  if (typeof type === 'string') {
    switch (type) {
      case 'null': return () => {};
      case 'boolean': return (reader) => {reader.need(1);};
      case 'float': return (reader) => {reader.need(4);};
      case 'double': return (reader) => {reader.need(8);};
      case 'string': case 'uuid': case 'binary': return (reader) => {reader.need(reader.int());};
      case 'variant': return (reader) => {for (const _ of variantFields) {reader.need(reader.int());}};
      case 'blob': return skipperOf(blobStruct, depth + 1);
      default: return (reader) => {reader.skipVarint();};
    }
  }
  switch (type.type) {
    case 'decimal': {
      const { size } = type;
      return size === undefined ? (reader) => {reader.need(reader.int());} : (reader) => {reader.need(size);};
    }
    case 'fixed': {const { size } = type; return (reader) => {reader.need(size);};}
    case 'vector': {const size = vectorBytes(type); return (reader) => {reader.need(size);};}
    case 'enum': return (reader) => {reader.skipVarint();};
    case 'array': {
      const skip = fieldSkipper(type.element, type.elementNullable, depth + 1, type.nullLast);
      return (reader) => {blocks(reader, () => {skip(reader);});};
    }
    case 'map': {
      const skip = fieldSkipper(type.value, type.valueNullable, depth + 1, type.nullLast);
      return (reader) => {blocks(reader, () => {reader.need(reader.int()); skip(reader);});};
    }
    case 'struct': {
      const skips = type.fields.map((field) => fieldSkipper(field.type, field.nullable, depth + 1, isNullLast(field)));
      return (reader) => {for (const skip of skips) {skip(reader);}};
    }
  }
}

function fieldSkipper(type: HudiType, nullable: boolean, depth: number, nullLast = false): Skip {
  const skip = skipperOf(type, depth);
  if (!nullable || type === 'null') {return skip;}
  const present = nullLast ? 0 : 2;
  return (reader) => {if (reader.byte() === present) {skip(reader);}};
}

/** @internal
 * Compiles a decoder that turns one stored record into an array with the wanted columns, in their order. Columns the
 * record does not have get their default.
 */
export function compileRecordDecoder(stored: HudiStruct, wanted: readonly HudiField[]): (reader: BinaryReader) => unknown[] {
  const targets = new Map<string, { slot: number; field: HudiField }[]>();
  const template: unknown[] = Array(wanted.length).fill(null);
  for (const [slot, field] of wanted.entries()) {
    const name = storedField(stored, field)?.name;
    if (name === undefined) {
      template[slot] = defaultValue(field.default, field.type);
      continue;
    }
    const list = targets.get(name) ?? [];
    list.push({ slot, field });
    targets.set(name, list);
  }
  const steps: ((reader: BinaryReader, row: unknown[]) => void)[] = [];
  let last = -1;
  for (const source of stored.fields) {
    const slots = targets.get(source.name);
    const nullLast = isNullLast(source);
    if (!slots) {
      const skip = fieldSkipper(source.type, source.nullable, 0, nullLast);
      steps.push((reader) => {skip(reader);});
      continue;
    }
    last = steps.length;
    const read = fieldReader(source.type, source.nullable, 0, nullLast);
    const converts = slots.map(({ slot, field }) => ({ slot, convert: requireConverter(source.type, field.type, field.name) }));
    const [first] = converts;
    if (converts.length === 1 && first && first.convert === same) {
      const { slot } = first;
      steps.push((reader, row) => {row[slot] = read(reader);});
      continue;
    }
    steps.push((reader, row) => {
      const value = read(reader);
      for (const { slot, convert } of converts) {row[slot] = value === null ? null : convert(value);}
    });
  }
  // Fields after the last wanted one need no decoding: every record carries its length.
  steps.length = last + 1;
  return (reader) => {
    const row = template.slice();
    for (const step of steps) {step(reader, row);}
    return row;
  };
}

/** @internal Decodes a whole stored value, such as a metadata record. */
export function compileDecoder(type: HudiType): (reader: BinaryReader) => unknown {
  return readerOf(type, 0);
}

function expected(type: HudiType, value: unknown): HudiError {
  return invalid(`Expected ${describeType(type)}, got ${value === null ? 'null' : typeof value}`);
}

function writerOf(type: HudiType, depth: number): Write {
  checkDepth(depth);
  if (typeof type === 'string') {
    switch (type) {
      case 'null': return () => {};
      case 'boolean': return (writer, value) => {writer.byte(value === true ? 1 : 0);};
      case 'int': case 'date': case 'time_millis': return (writer, value) => {writer.int(value as number);};
      case 'float': return (writer, value) => {writer.float(value as number);};
      case 'double': return (writer, value) => {writer.double(value as number);};
      case 'string': case 'uuid': return (writer, value) => {writer.string(value as string);};
      case 'binary': return writeBytes;
      case 'variant': return (writer, value) => {
        for (const name of variantFields) {writeBytes(writer, (value as Record<string, unknown>)[name]);}
      };
      case 'blob': return writerOf(blobStruct, depth + 1);
      default: return (writer, value) => {writer.long(value as bigint);};
    }
  }
  switch (type.type) {
    case 'decimal': {
      const { size } = type;
      return size === undefined
        ? (writer, value) => {writeBytes(writer, encodeUnscaledMinimal(value as bigint));}
        : (writer, value) => {writer.raw(encodeUnscaled(value as bigint, size));};
    }
    case 'fixed': case 'vector': {
      const size = type.type === 'fixed' ? type.size : vectorBytes(type);
      return (writer, value) => {
        if (!(value instanceof Uint8Array) || value.length !== size) {throw expected(type, value);}
        writer.raw(value);
      };
    }
    case 'enum': {
      const { symbols } = type;
      return (writer, value) => {
        const index = symbols.indexOf(value as string);
        if (index < 0) {throw expected(type, value);}
        writer.int(index);
      };
    }
    case 'array': {
      const write = fieldWriter(type.element, type.elementNullable, depth + 1, type.nullLast);
      return (writer, value) => {
        const items = value as unknown[];
        if (items.length > 0) {
          writer.int(items.length);
          for (const item of items) {write(writer, item);}
        }
        writer.byte(0);
      };
    }
    case 'map': {
      const write = fieldWriter(type.value, type.valueNullable, depth + 1, type.nullLast);
      return (writer, value) => {
        const items = value as Map<string, unknown>;
        if (items.size > 0) {
          writer.int(items.size);
          for (const [key, item] of items) {writer.string(key); write(writer, item);}
        }
        writer.byte(0);
      };
    }
    case 'struct': {
      const names = type.fields.map(({ name }) => name);
      const writes = type.fields.map((field) => fieldWriter(field.type, field.nullable, depth + 1, isNullLast(field), field.name));
      return (writer, value) => {
        const items = value as Record<string, unknown>;
        for (let index = 0; index < writes.length; index++) {(writes[index] as Write)(writer, items[names[index] as string] ?? null);}
      };
    }
  }
}

function writeBytes(writer: BinaryWriter, value: unknown): void {
  const bytes = value as Uint8Array;
  writer.int(bytes.length);
  writer.raw(bytes);
}

function fieldWriter(type: HudiType, nullable: boolean, depth: number, nullLast = false, name?: string): Write {
  const write = writerOf(type, depth);
  if (type === 'null') {return write;}
  if (!nullable) {
    return (writer, value) => {
      if (value === null || value === undefined) {throw invalid(`${name === undefined ? 'A value' : `Column ${name}`} must not be null`);}
      write(writer, value);
    };
  }
  const present = nullLast ? 0 : 2;
  return (writer, value) => {
    if (value === null || value === undefined) {writer.byte(2 - present); return;}
    writer.byte(present);
    write(writer, value);
  };
}

/** @internal Compiles an encoder for records given as arrays with one value per field of `schema`. */
export function compileRecordEncoder(schema: HudiStruct): (writer: BinaryWriter, row: readonly unknown[]) => void {
  const writes = schema.fields.map((field) => fieldWriter(field.type, field.nullable, 0, isNullLast(field), field.name));
  return (writer, row) => {
    for (let index = 0; index < writes.length; index++) {(writes[index] as Write)(writer, row[index]);}
  };
}

/** @internal Encodes a whole value, such as a metadata record. */
export function compileEncoder(type: HudiType): (writer: BinaryWriter, value: unknown) => void {
  return writerOf(type, 0);
}
