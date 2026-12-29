import { decimal, field, fixedSizeList, list, RecordBatch, schema, struct, timestamp, vectorFromArray, vectorFromBuffers } from 'arrow-typescript';
import type { DataType, Field, Schema, Values, Vector } from 'arrow-typescript';
import { corrupt, invalid, UnsupportedHudiFeatureError } from './errors.js';
import type { ColumnarScanOptions } from './read-options.js';
import { valueReader } from './row-values.js';
import { vectorBytes } from './schema.js';
import type { HudiField, HudiType, HudiVector } from './schema.js';
import type { HudiTableReader } from './table-read.js';
import { same } from './values.js';
import type { Convert } from './values.js';

interface Encoding {
  readonly type: DataType;
  readonly read?: Convert;
}

function nullable(read: Convert): Convert {
  return (value) => value === null || value === undefined ? null : read(value);
}

// The scan already holds dates in days, timestamps in their declared unit and decimals as coefficients.
function encoding(type: HudiType, path: string): Encoding {
  if (typeof type === 'string') {
    switch (type) {
      case 'boolean': return { type: 'bool' };
      case 'int': return { type: 'int32' };
      case 'long': return { type: 'int64' };
      case 'float': return { type: 'float32' };
      case 'double': return { type: 'float64' };
      case 'string': case 'uuid': return { type: 'utf8' };
      case 'null': case 'binary': return { type };
      case 'date': return { type: 'date32' };
      case 'timestamp': return { type: timestamp('us', 'UTC') };
      case 'timestamp_millis': return { type: timestamp('ms', 'UTC') };
      case 'timestamp_ntz': return { type: timestamp('us') };
      case 'timestamp_ntz_millis': return { type: timestamp('ms') };
      case 'time_millis': return { type: { kind: 'time', unit: 'ms' } };
      case 'time_micros': return { type: { kind: 'time', unit: 'us' } };
      case 'variant': case 'blob':
        throw new UnsupportedHudiFeatureError(`Use a row read for ${type} column ${path}, or select other columns for Arrow`);
    }
  }
  switch (type.type) {
    case 'enum': return { type: 'utf8' };
    case 'fixed': return { type: { kind: 'fixedSizeBinary', byteWidth: type.size } };
    case 'decimal': {
      if (type.precision > 76) {throw new UnsupportedHudiFeatureError(`Arrow supports up to 76 decimal digits in column ${path}`);}
      return { type: decimal(type.precision, type.scale, type.precision > 38 ? 256 : 128) };
    }
    case 'vector': {
      const element = { float: 'float32', double: 'float64', int8: 'int8' } as const;
      const read = valueReader(type);
      return {
        type: fixedSizeList(element[type.element], type.dimension, false),
        read: (value) => Array.from(read(value) as ArrayLike<number>),
      };
    }
    case 'array': {
      const item = encoding(type.element, path + '[]');
      const result = list(item.type, type.elementNullable);
      if (!item.read) {return { type: result };}
      const read = nullable(item.read);
      return { type: result, read: (value) => (value as unknown[]).map(read) };
    }
    case 'map': {
      const item = encoding(type.value, path + '{}');
      const entries = struct([field('key', 'utf8', false), field('value', item.type, type.valueNullable)]);
      const result = { kind: 'map', child: field('entries', entries, false), keysSorted: false } as const;
      if (!item.read) {return { type: result };}
      const read = nullable(item.read);
      return { type: result, read: (value) => Array.from(value as Map<string, unknown>, ([key, entry]) => [key, read(entry)]) };
    }
    case 'struct': {
      const children = type.fields.map((child) => column(child, path + '.' + child.name));
      const result = struct(children.map((child) => child.field));
      const steps = children.filter((child) => child.read !== same).map((child) => ({ name: child.field.name, read: nullable(child.read) }));
      if (!steps.length) {return { type: result };}
      return { type: result, read: (value) => {
        const row = { ...value as Record<string, unknown> };
        for (const { name, read } of steps) {row[name] = read(row[name]);}
        return row;
      } };
    }
  }
}

function column({ name, type, nullable, doc }: HudiField, path: string): { field: Field; read: Convert } {
  const encoded = encoding(type, path);
  return { field: field(name, encoded.type, nullable, doc ? { 'hudi.doc': doc } : {}), read: encoded.read ?? same };
}

function projection(fields: readonly HudiField[]) {
  const columns = fields.map((item) => column(item, item.name));
  // Top-level vectors can be packed directly. Nested vectors use the element reader above.
  const readers = columns.map(({ field: { type }, read }) => typeof type === 'object' && type.kind === 'fixedSizeList' ? same : read);
  return { layout: schema(columns.map((item) => item.field)), readers };
}

// Each Hudi embedding is already a contiguous block of numbers. Copy one block per row
// into the Arrow child buffer, keeping null rows in the parent's validity bitmap.
function embeddings(source: HudiVector, type: Extract<DataType, { kind: 'fixedSizeList' }>, values: ArrayLike<unknown>): Vector {
  const { length } = values;
  const width = vectorBytes(source);
  const elements = length * source.dimension;
  if (elements > 0x7fffffff) {throw invalid('Choose a smaller batchSize to fit these vectors in one Arrow batch');}
  const data = new Uint8Array(length * width);
  const valid = new Uint8Array(Math.ceil(length / 8));
  let nulls = 0;
  for (let row = 0; row < length; row++) {
    const bytes = values[row];
    if (bytes === null || bytes === undefined) {nulls++; continue;}
    if (!(bytes instanceof Uint8Array) || bytes.length !== width) {throw corrupt('Invalid Hudi vector width');}
    data.set(bytes, row * width);
    valid[row >>> 3] = valid[row >>> 3]! | (1 << (row & 7));
  }
  const child = vectorFromBuffers(type.child.type, { data, length: elements });
  return vectorFromBuffers(type, { length, children: [child], ...(nulls && { nullBitmap: valid }) });
}

/** The Arrow schema of a projection, even when the scan has no matching rows. */
export function arrowSchema<RowType extends object>(
  table: HudiTableReader<RowType>, { columns }: Pick<ColumnarScanOptions<RowType>, 'columns'> = {},
): Schema {
  return projection(table._selectColumns(columns)).layout;
}

/** Read a snapshot as Apache Arrow record batches, in the same order as scanColumnar(). */
export function scanArrow<RowType extends object>(
  table: HudiTableReader<RowType>, options: ColumnarScanOptions<RowType> = {},
): AsyncGenerator<RecordBatch, void, undefined> {
  return table._scanColumnar(options as ColumnarScanOptions, (fields) => {
    const { layout, readers } = projection(fields);
    return { readers, build(vectors, rows) {
      const columns = layout.fields.map(({ name, type }, slot) => {
        if (typeof type === 'object' && type.kind === 'fixedSizeList') {
          return embeddings(fields[slot]!.type as HudiVector, type, vectors[slot]!);
        }
        try {return vectorFromArray(vectors[slot] as Values, type);}
        catch (error) {throw corrupt(`Invalid Arrow values for column ${name}`, error);}
      });
      return new RecordBatch(layout, columns, rows);
    } };
  });
}
