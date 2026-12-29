import { BinaryWriter, compileRecordEncoder } from './avro-binary.js';
import { compareUtf8 } from './bytes.js';
import { writeHFile } from './hfile.js';
import { blockKinds, deleteDecimalScale, Header } from './log-format.js';
import type { BlockKind } from './log-format.js';
import type { ColumnVector } from './parquet-read.js';
import { encodePositions } from './roaring-bitmap.js';
import type { HudiStruct, HudiType } from './schema.js';
import { concatBytes, encodeUtf8 } from './text.js';
import { decimalLimit, encodeUnscaledMinimal, rescale } from './values.js';

const formatVersion = 1;
const contentVersion = 3;

/** @internal One block of a log file, ready to be written. */
export function encodeLogBlock(kind: BlockKind, header: ReadonlyMap<number, string>, content: Uint8Array): Uint8Array {
  const entries = [...header].map(([key, value]) => [key, encodeUtf8(value)] as const);
  const headerBytes = entries.reduce((size, [, value]) => size + 8 + value.length, 4);
  // Format version, block kind, header, content length, content, empty footer and the length once more.
  const length = 4 + 4 + headerBytes + 8 + content.length + 4 + 8;
  const writer = new BinaryWriter(6 + 8 + length);
  writer.raw(magic);
  writer.int64(BigInt(length));
  writer.int32(formatVersion);
  writer.int32(blockKinds.indexOf(kind));
  writer.int32(entries.length);
  for (const [key, value] of entries) {
    writer.int32(key);
    writer.int32(value.length);
    writer.raw(value);
  }
  writer.int64(BigInt(content.length));
  writer.raw(content);
  writer.int32(0);
  writer.int64(BigInt(length + 6));
  return writer.finish();
}

const magic = encodeUtf8('#HUDI#');
const blockBytes = 128 << 20;

/** Rows as Avro records, cut into parts of limited size. */
function* encodeRows(schema: HudiStruct, columns: readonly ColumnVector[], rows: ArrayLike<number>): Generator<{ content: Uint8Array; from: number; to: number }> {
  const encode = compileRecordEncoder(schema);
  const row: unknown[] = Array(columns.length);
  let from = 0;
  while (from < rows.length) {
    const writer = new BinaryWriter(1 << 16);
    writer.int32(contentVersion);
    writer.int32(0);
    let index = from;
    for (; index < rows.length && (index === from || writer.length < blockBytes); index++) {
      const start = writer.length;
      writer.int32(0);
      const at = rows[index] as number;
      for (let column = 0; column < columns.length; column++) {row[column] = (columns[column] as ColumnVector)[at];}
      encode(writer, row);
      writer.setInt32(start, writer.length - start - 4);
    }
    writer.setInt32(4, index - from);
    yield { content: writer.finish(), from, to: index };
    from = index;
  }
}

/** @internal Where the rows of a block are in the base file they change. The rows have to come in this order. */
export interface RowPositions {
  readonly baseInstant: string;
  readonly positions: ArrayLike<number>;
}

function positionHeader(positions: RowPositions | undefined, from: number, to: number): [number, string][] {
  if (!positions) {return [];}
  const own = Float64Array.from({ length: to - from }, (_, index) => positions.positions[from + index] as number);
  return [[Header.recordPositions, encodePositions(own)], [Header.positionsBaseInstant, positions.baseInstant]];
}

/** @internal Data blocks with the given rows. The columns follow the schema. */
export function encodeDataBlocks(
  kind: 'avro' | 'cdc', instant: string, schema: HudiStruct, schemaText: string, columns: readonly ColumnVector[], rows: ArrayLike<number>, positions?: RowPositions,
): Uint8Array[] {
  return Array.from(encodeRows(schema, columns, rows), ({ content, from, to }) => encodeLogBlock(kind, new Map([
    [Header.instantTime, instant], [Header.schema, schemaText], ...positionHeader(positions, from, to),
  ]), content));
}

/** @internal A key to delete. An `ordering` keeps rows with a higher one. Without it the delete always applies. */
export interface KeyDelete {
  readonly key: string;
  readonly partition: string;
  readonly ordering?: unknown;
}

type WriteValue = (writer: BinaryWriter, value: unknown) => void;

const branch = (index: number, write: WriteValue): WriteValue => (writer, value) => {writer.int(index); write(writer, value);};

const deleteDecimalLimit = decimalLimit(30);

/**
 * @internal Only use a delete block when readers can compare the original ordering.
 * Spark and hudi-rs disagree on millisecond timestamp units. Decimals have a fixed scale in the block.
 */
export function fitsDeleteOrdering(type: HudiType, value: unknown): boolean {
  if (value === null || value === undefined) {return true;}
  if (type === 'timestamp_millis' || type === 'timestamp_ntz_millis') {return false;}
  if (typeof type === 'object' && type.type === 'decimal') {
    const encoded = rescale(value as bigint, type.scale, deleteDecimalScale);
    return encoded > -deleteDecimalLimit && encoded < deleteDecimalLimit && rescale(encoded, deleteDecimalScale, type.scale) === value;
  }
  return true;
}

function orderingWriter(type: HudiType): WriteValue {
  const text = branch(7, (writer, value) => {writer.string(value as string);});
  const bytes: WriteValue = (writer, value) => {writer.int((value as Uint8Array).length); writer.raw(value as Uint8Array);};
  if (typeof type === 'object') {
    if (type.type === 'decimal') {
      const { scale } = type;
      return branch(9, (writer, value) => {bytes(writer, encodeUnscaledMinimal(rescale(value as bigint, scale, deleteDecimalScale)));});
    }
    return type.type === 'enum' ? text : branch(6, bytes);
  }
  switch (type) {
    case 'boolean': return branch(1, (writer, value) => {writer.byte(value ? 1 : 0);});
    case 'int': case 'time_millis': return branch(2, (writer, value) => {writer.int(value as number);});
    case 'float': return branch(4, (writer, value) => {writer.float(value as number);});
    case 'double': return branch(5, (writer, value) => {writer.double(value as number);});
    case 'binary': return branch(6, bytes);
    case 'date': return branch(8, (writer, value) => {writer.int(value as number);});
    case 'timestamp': case 'timestamp_millis': return branch(11, (writer, value) => {writer.long(value as bigint);});
    case 'string': case 'uuid': return text;
    default: return branch(3, (writer, value) => {writer.long(value as bigint);});
  }
}

const noOrdering = branch(2, (writer) => {writer.int(0);});

/** @internal A delete block. `types` are those of the table's ordering fields. */
export function encodeDeleteBlock(instant: string, deletes: readonly KeyDelete[], types: readonly HudiType[] = [], positions?: RowPositions): Uint8Array {
  const writers = types.map(orderingWriter);
  const single: WriteValue = (writer, value) => {(value === null || value === undefined ? noOrdering : writers[0] ?? noOrdering)(writer, value);};
  const list: WriteValue = (writer, value) => {
    if (!Array.isArray(value)) {noOrdering(writer, value); return;}
    writer.int(12);
    writer.int(1);
    writer.int(value.length);
    for (const [index, item] of value.entries()) {
      if (item === null || item === undefined) {writer.int(0);} else {(writers[index] as WriteValue)(writer, item);}
    }
    writer.int(0);
  };
  const ordering = writers.length > 1 ? list : single;
  const writer = new BinaryWriter(64 + deletes.length * 48);
  writer.int32(contentVersion);
  writer.int32(0);
  if (deletes.length > 0) {writer.int(deletes.length);}
  for (const entry of deletes) {
    writer.int(1);
    writer.string(entry.key);
    writer.int(1);
    writer.string(entry.partition);
    ordering(writer, entry.ordering);
  }
  writer.int(0);
  writer.setInt32(4, writer.length - 8);
  return encodeLogBlock('delete', new Map([[Header.instantTime, instant], ...positionHeader(positions, 0, deletes.length)]), writer.finish());
}

/** @internal A command that takes back every block of an earlier instant in the same file group. */
export function encodeRollbackBlock(instant: string, target: string): Uint8Array {
  return encodeLogBlock('command', new Map([[Header.instantTime, instant], [Header.targetInstantTime, target], [Header.commandType, '0']]), new Uint8Array());
}

/** @internal A block of the metadata table: records by key, stored as an HFile. */
export async function encodeKeyedBlock(instant: string, schemaText: string, records: ReadonlyMap<string, Uint8Array>, compression: 'none' | 'gzip'): Promise<Uint8Array> {
  const entries = Array.from(records, ([key, value]) => ({ key, value })).sort((left, right) => compareUtf8(left.key, right.key));
  const content = await writeHFile(entries, { compression, fileInfo: new Map([['schema', encodeUtf8(schemaText)]]) });
  return encodeLogBlock('hfile', new Map([[Header.instantTime, instant], [Header.schema, schemaText]]), content);
}

/** @internal */
export function joinBlocks(blocks: readonly Uint8Array[]): Uint8Array {
  return blocks.length === 1 ? blocks[0] as Uint8Array : concatBytes(blocks);
}
