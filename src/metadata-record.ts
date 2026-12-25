import { BinaryReader, BinaryWriter } from './avro-binary.js';
import { encodeBase64 } from './bytes.js';
import { corrupt } from './errors.js';
import { indexHash, md5 } from './hash.js';
import { formatInstant, parseInstantTime } from './instant.js';
import type { TimelineZone } from './instant.js';
import { metadataSchemaText } from './metadata-schema.js';
import { encodeUtf8, isRecord } from './text.js';

/** @internal What the rows of a metadata table are about. */
export const MetadataKind = {
  allPartitions: 1, files: 2, columnStats: 3, bloomFilter: 4, recordIndex: 5, partitionStats: 6, secondaryIndex: 7,
} as const;

/** @internal Key of the row that lists all partitions. */
export const ALL_PARTITIONS_KEY = '__all_partitions__';

const wrapperTypes = [
  'boolean', 'int', 'long', 'float', 'double', 'bytes', 'string', 'date', 'decimal', 'time', 'timestamp', 'local-date',
] as const;
const wrapperNames = [
  'BooleanWrapper', 'IntWrapper', 'LongWrapper', 'FloatWrapper', 'DoubleWrapper', 'BytesWrapper', 'StringWrapper', 'DateWrapper',
  'DecimalWrapper', 'TimeMicrosWrapper', 'TimestampMicrosWrapper', 'LocalDateWrapper',
] as const;

/** @internal A smallest or largest value, with the wrapper it is stored in. */
export interface StatValue {
  readonly type: (typeof wrapperTypes)[number] | 'array';
  readonly value: unknown;
}

/** @internal Value ranges and counts of one column of a file or partition. */
export interface ColumnStats {
  /** Name of the file, or the path of the partition. */
  readonly file: string;
  readonly column: string;
  readonly min: StatValue | null;
  readonly max: StatValue | null;
  readonly values: number;
  readonly nulls: number;
  readonly size: number;
  readonly plainSize: number;
  readonly deleted: boolean;
  /** Replaces older statistics instead of widening them. */
  readonly tight: boolean;
  /** Position in Java's `ValueType`, which says how to read the wrapped values. Missing before table version 9. */
  readonly valueType?: { readonly ordinal: number; readonly info: string | null } | undefined;
}

/** @internal Where a row is, as the record index knows it. */
export interface RecordLocation {
  readonly partition: string;
  readonly fileId: string;
  /** When the row was first written, in epoch milliseconds. */
  readonly instantMs: number;
  readonly position?: number | undefined;
}

/** @internal */
export interface FileInfo {
  readonly size: number;
  readonly deleted: boolean;
}

/** @internal */
export interface StoredBloomFilter {
  readonly type: string;
  readonly instant: string;
  readonly bytes: Uint8Array;
  readonly deleted: boolean;
}

/** @internal A row of a metadata table. */
export interface MetadataRecord {
  readonly kind: number;
  readonly files?: ReadonlyMap<string, FileInfo>;
  readonly bloomFilter?: StoredBloomFilter;
  readonly stats?: ColumnStats;
  readonly location?: RecordLocation;
  readonly secondary?: { readonly deleted: boolean };
}

type Read = (reader: BinaryReader) => unknown;

const primitiveReaders: Readonly<Record<string, Read>> = {
  null: () => null, boolean: (reader) => reader.byte() !== 0, int: (reader) => reader.int(), long: (reader) => reader.long(),
  float: (reader) => reader.float(), double: (reader) => reader.double(), bytes: (reader) => reader.raw(reader.int()),
  string: (reader) => reader.string(),
};

/** Reads the blocks of an Avro array or map. */
function readItems(reader: BinaryReader, item: () => void): void {
  for (;;) {
    let count = reader.int();
    if (count === 0) {return;}
    if (count < 0) {count = -count; reader.skipVarint();}
    for (let index = 0; index < count; index++) {item();}
  }
}

/** Compiles a reader for the few shapes that metadata schemas have. Values in wrapper records come back as {@link StatValue}. */
function compile(schema: unknown, named: Map<string, Read>): Read {
  if (typeof schema === 'string') {
    const read = primitiveReaders[schema] ?? named.get(schema.slice(schema.lastIndexOf('.') + 1));
    if (!read) {throw corrupt(`The schema of a metadata file refers to the unknown type ${schema}`);}
    return read;
  }
  if (Array.isArray(schema)) {
    const branches = schema.map((branch) => compile(branch, named));
    return (reader) => {
      const branch = branches[reader.int()];
      if (!branch) {throw corrupt('A metadata row has an invalid union');}
      return branch(reader);
    };
  }
  if (!isRecord(schema)) {throw corrupt('A metadata file has an invalid schema');}
  switch (schema.type) {
    case 'record': {
      const name = String(schema.name);
      const fields = Array.isArray(schema.fields) ? schema.fields.filter(isRecord) : [];
      const readers = fields.map((field): [string, Read] => [String(field.name), compile(field.type, named)]);
      const wrapper = (wrapperNames as readonly string[]).indexOf(name);
      const [first] = readers;
      let read: Read;
      if (wrapper >= 0 && first) {
        const type = wrapperTypes[wrapper];
        read = (reader) => ({ type, value: first[1](reader) });
      } else if (name === 'ArrayWrapper' && first) {
        read = (reader) => ({ type: 'array', value: first[1](reader) });
      } else {
        read = (reader) => {
          const row: Record<string, unknown> = {};
          for (const [field, value] of readers) {row[field] = value(reader);}
          return row;
        };
      }
      named.set(name, read);
      return read;
    }
    case 'array': {
      const item = compile(schema.items, named);
      return (reader) => {
        const items: unknown[] = [];
        readItems(reader, () => {items.push(item(reader));});
        return items;
      };
    }
    case 'map': {
      const value = compile(schema.values, named);
      return (reader) => {
        const items = new Map<string, unknown>();
        readItems(reader, () => {items.set(reader.string(), value(reader));});
        return items;
      };
    }
    default: return compile(schema.type, named);
  }
}

const count = (value: unknown): number => value === null || value === undefined ? 0 : Number(value);
const text = (value: unknown): string => typeof value === 'string' ? value : '';

function hex(value: bigint, start: number, end: number): string {
  return BigInt.asUintN(64, value).toString(16).padStart(16, '0').slice(start, end);
}

function toLocation(info: Record<string, unknown>): RecordLocation {
  const { fileIdHighBits: high, fileIdLowBits: low, fileIndex, fileIdEncoding, position } = info;
  let fileId = text(info.fileId);
  if (count(fileIdEncoding) === 0 && typeof high === 'bigint' && typeof low === 'bigint') {
    fileId = `${hex(high, 0, 8)}-${hex(high, 8, 12)}-${hex(high, 12, 16)}-${hex(low, 0, 4)}-${hex(low, 4, 16)}`;
    if (typeof fileIndex === 'number' && fileIndex !== -1) {fileId += `-${fileIndex}`;}
  }
  return {
    partition: text(info.partitionName), fileId, instantMs: count(info.instantTime),
    ...(typeof position === 'bigint' && { position: Number(position) }),
  };
}

function toStats(info: Record<string, unknown>): ColumnStats {
  const valueType = isRecord(info.valueType) ? info.valueType : undefined;
  return {
    file: text(info.fileName), column: text(info.columnName), min: info.minValue as StatValue | null, max: info.maxValue as StatValue | null,
    values: count(info.valueCount), nulls: count(info.nullCount), size: count(info.totalSize), plainSize: count(info.totalUncompressedSize),
    deleted: info.isDeleted === true, tight: info.isTightBound === true,
    ...(valueType && { valueType: { ordinal: count(valueType.typeOrdinal), info: typeof valueType.additionalInfo === 'string' ? valueType.additionalInfo : null } }),
  };
}

const decoders = new Map<string, (value: Uint8Array) => MetadataRecord>();

/** @internal Compiles a decoder for the values of a metadata file, given the schema in that file. */
export function metadataDecoder(schemaText: string): (value: Uint8Array) => MetadataRecord {
  const known = decoders.get(schemaText);
  if (known) {return known;}
  let schema: unknown;
  try {schema = JSON.parse(schemaText);} catch (error) {throw corrupt('The schema of a metadata file is not valid JSON', error);}
  const read = compile(schema, new Map());
  const decode = (value: Uint8Array): MetadataRecord => {
    const row = read(new BinaryReader(value)) as Record<string, unknown>;
    const { filesystemMetadata: files, BloomFilterMetadata: bloom, ColumnStatsMetadata: stats, recordIndexMetadata: location,
      SecondaryIndexMetadata: secondary } = row;
    return {
      kind: count(row.type),
      ...(files instanceof Map && {
        files: new Map([...files as Map<string, Record<string, unknown>>].map(([name, { size, isDeleted }]) =>
          [name, { size: count(size), deleted: isDeleted === true }])),
      }),
      ...(isRecord(bloom) && {
        bloomFilter: {
          type: text(bloom.type), instant: text(bloom.timestamp), bytes: bloom.bloomFilter as Uint8Array, deleted: bloom.isDeleted === true,
        },
      }),
      ...(isRecord(stats) && { stats: toStats(stats) }),
      ...(isRecord(location) && { location: toLocation(location) }),
      ...(isRecord(secondary) && { secondary: { deleted: secondary.isDeleted === true } }),
    };
  };
  decoders.set(schemaText, decode);
  return decode;
}

function writeOptional<Value>(writer: BinaryWriter, value: Value | null | undefined, write: (value: Value) => void): void {
  if (value === null || value === undefined) {writer.byte(0); return;}
  writer.byte(2);
  write(value);
}

function writeStatValue(writer: BinaryWriter, stat: StatValue | null): void {
  if (stat === null) {writer.byte(0); return;}
  const { type, value } = stat;
  if (type === 'array') {
    writer.int(wrapperTypes.length + 1);
    writeOptional(writer, value as (StatValue | null)[] | null, (items) => {
      if (items.length > 0) {
        writer.int(items.length);
        for (const item of items) {writeStatValue(writer, item);}
      }
      writer.byte(0);
    });
    return;
  }
  writer.int(wrapperTypes.indexOf(type) + 1);
  switch (type) {
    case 'boolean': writer.byte(value === true ? 1 : 0); break;
    case 'int': case 'date': case 'local-date': writer.int(value as number); break;
    case 'long': case 'time': case 'timestamp': writer.long(value as bigint); break;
    case 'float': writer.float(value as number); break;
    case 'double': writer.double(value as number); break;
    case 'string': writer.string(value as string); break;
    default: writer.int((value as Uint8Array).length); writer.raw(value as Uint8Array);
  }
}

const uuidFileId = /^([0-9a-f]{8})-([0-9a-f]{4})-([0-9a-f]{4})-([0-9a-f]{4})-([0-9a-f]{12})(?:-(\d+))?$/u;

/** @internal Encodes a metadata row for a file with {@link metadataSchemaText}. Files repeat the key only next to the value. */
export function encodeMetadata(record: MetadataRecord, key = ''): Uint8Array {
  const writer = new BinaryWriter();
  for (let index = 0; index < 5; index++) {writer.byte(0);}
  writer.string(key);
  writer.int(record.kind);
  writeOptional(writer, record.files, (files) => {
    if (files.size > 0) {
      writer.int(files.size);
      for (const [name, { size, deleted }] of files) {
        writer.string(name);
        writer.long(BigInt(size));
        writer.byte(deleted ? 1 : 0);
      }
    }
    writer.byte(0);
  });
  writeOptional(writer, record.bloomFilter, ({ type, instant, bytes, deleted }) => {
    writer.string(type);
    writer.string(instant);
    writer.int(bytes.length);
    writer.raw(bytes);
    writer.byte(deleted ? 1 : 0);
  });
  writeOptional(writer, record.stats, (stats) => {
    writeOptional(writer, stats.file, (file) => {writer.string(file);});
    writeOptional(writer, stats.column, (column) => {writer.string(column);});
    writeStatValue(writer, stats.min);
    writeStatValue(writer, stats.max);
    for (const value of [stats.values, stats.nulls, stats.size, stats.plainSize]) {
      writeOptional(writer, value, (number) => {writer.long(BigInt(number));});
    }
    writer.byte(stats.deleted ? 1 : 0);
    writer.byte(stats.tight ? 1 : 0);
    writeOptional(writer, stats.valueType, ({ ordinal, info }) => {
      writer.int(ordinal);
      writeOptional(writer, info, (value) => {writer.string(value);});
    });
  });
  writeOptional(writer, record.location, ({ partition, fileId, instantMs, position }) => {
    const uuid = uuidFileId.exec(fileId);
    const [, a = '', b = '', c = '', d = '', e = '', index] = uuid ?? [];
    writeOptional(writer, partition, (value) => {writer.string(value);});
    writeOptional(writer, uuid ? BigInt.asIntN(64, BigInt(`0x${a}${b}${c}`)) : -1n, (value) => {writer.long(value);});
    writeOptional(writer, uuid ? BigInt.asIntN(64, BigInt(`0x${d}${e}`)) : -1n, (value) => {writer.long(value);});
    writeOptional(writer, index === undefined ? -1 : Number(index), (value) => {writer.int(value);});
    writeOptional(writer, uuid ? '' : fileId, (value) => {writer.string(value);});
    writeOptional(writer, instantMs, (value) => {writer.long(BigInt(value));});
    writer.int(uuid ? 0 : 1);
    writeOptional(writer, position, (value) => {writer.long(BigInt(value));});
  });
  writeOptional(writer, record.secondary, ({ deleted }) => {writer.byte(deleted ? 1 : 0);});
  return writer.finish();
}

/** @internal The instant in a {@link RecordLocation}, as text. */
export function locationInstant({ instantMs }: RecordLocation, zone: TimelineZone): string {
  return formatInstant(new Date(instantMs), zone);
}

/** @internal */
export function instantMillis(time: string, zone: TimelineZone): number {
  const date = parseInstantTime(time, zone);
  if (!date) {throw corrupt(`Invalid instant time ${time}`);}
  return date.getTime();
}

/** @internal How a partition is called in a metadata table: unpartitioned tables have the partition `.`. */
export function partitionName(partition: string): string {
  return partition === '' ? '.' : partition;
}

const hashed = new Map<string, string>();

function hashedName(name: string): string {
  let hash = hashed.get(name);
  if (hash === undefined) {
    hash = encodeBase64(indexHash(name));
    if (hashed.size >= 65_536) {hashed.clear();}
    hashed.set(name, hash);
  }
  return hash;
}

/** @internal Key of a file's statistics for one column. */
export function columnStatsKey(partition: string, file: string, column: string): string {
  return hashedName(column) + hashedName(partitionName(partition)) + encodeBase64(md5(encodeUtf8(file)));
}

/** @internal Key of a partition's statistics for one column. */
export function partitionStatsKey(partition: string, column: string): string {
  return hashedName(column) + hashedName(partitionName(partition));
}

/** @internal Key of a partition's statistics in an expression index, which has them next to those of files. */
export function expressionPartitionKey(partition: string, column: string): string {
  return hashedName(column) + hashedName('__partition_stat__') + hashedName(partitionName(partition));
}

/** @internal Key of a file's Bloom filter. */
export function bloomFilterKey(partition: string, file: string): string {
  return hashedName(partitionName(partition)) + encodeBase64(md5(encodeUtf8(file)));
}

const nullKey = '\0';

function escapeKey(value: string | null): string {
  return value === null ? nullKey : value.replace(/[\\$\0]/gu, String.raw`\$&`);
}

function unescapeKey(value: string): string | null {
  return value === nullKey ? null : value.replace(/\\([\s\S])/gu, '$1');
}

/** @internal The start of all secondary index keys with one value. */
export function secondaryPrefix(value: string | null): string {
  return `${escapeKey(value)}$`;
}

/** @internal Key of a secondary index entry, which leads from a column's value to the key of its row. */
export function secondaryKey(value: string | null, recordKey: string): string {
  return secondaryPrefix(value) + escapeKey(recordKey);
}

/** @internal Splits a {@link secondaryKey}. `prefix` is the part that decides about its file group. */
export function splitSecondaryKey(key: string): { readonly prefix: string; readonly value: string | null; readonly recordKey: string } {
  for (let index = 0; index < key.length; index++) {
    const char = key[index];
    if (char === '\\') {index++; continue;}
    if (char === '$') {
      return { prefix: key.slice(0, index + 1), value: unescapeKey(key.slice(0, index)), recordKey: unescapeKey(key.slice(index + 1)) ?? '' };
    }
  }
  throw corrupt('A secondary index has a key without a record key');
}

export { metadataSchemaText };
