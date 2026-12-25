import { statsRange, unknownSummary } from './column-range.js';
import type { IndexDefinition } from './index-definitions.js';
import type { ColumnStats, StatValue } from './metadata-record.js';
import { MetadataPartition } from './metadata-table.js';
import { comparator } from './ordering.js';
import type { ColumnVector } from './parquet-read.js';
import type { ColumnSummary } from './parquet-write.js';
import { COMMIT_TIME_FIELD, fieldOf, isMetaField, kindOf, PARTITION_PATH_FIELD, RECORD_KEY_FIELD, withMetaFields } from './schema.js';
import type { HudiField, HudiStruct, HudiType } from './schema.js';
import type { Setting } from './key-generator.js';
import { encodeUnscaledMinimal, rescale } from './values.js';

/** Precision and scale of decimals in the statistics of table version 8. */
const oldDecimal = { precision: 30, scale: 15 };
const alwaysIndexed = [COMMIT_TIME_FIELD, PARTITION_PATH_FIELD, RECORD_KEY_FIELD];

/** @internal How the statistics of a table are written: with the types of their columns since table version 9. */
export type StatsVersion = 1 | 2;

function isIndexable(type: HudiType, version: StatsVersion): boolean {
  if (typeof type === 'object') {
    if (type.type === 'decimal') {
      return version === 2 || type.scale <= oldDecimal.scale && type.precision + oldDecimal.scale - type.scale <= oldDecimal.precision;
    }
    return type.type === 'fixed' && version === 2;
  }
  // The older form cannot tell milliseconds from microseconds.
  return type !== 'variant' && type !== 'blob' && type !== 'null' && (version === 2 || type !== 'timestamp_millis' && type !== 'timestamp_ntz_millis');
}

/** @internal The columns that Hudi keeps statistics of: those named in the settings, or the first ones. */
export function columnsToIndex(schema: HudiStruct, metaFields: boolean, version: StatsVersion, setting: Setting): string[] {
  const named = (setting('hoodie.metadata.index.column.stats.column.list') ?? '').split(',').map((name) => name.trim()).filter((name) => name !== '');
  const most = Number(setting('hoodie.metadata.index.column.stats.max.columns.to.index') ?? 32);
  const own = schema.fields.filter(({ name, type }) => !isMetaField(name) && isIndexable(type, version)).map(({ name }) => name);
  const chosen = named.length > 0 ? named.filter((name) => own.includes(name)) : own.slice(0, most);
  return metaFields ? [...alwaysIndexed, ...chosen] : chosen;
}

/** @internal */
export function columnStatsDefinition(columns: readonly string[], version: StatsVersion): IndexDefinition {
  const name = MetadataPartition.columnStats;
  return { name, type: name, function: name, sourceFields: columns, options: {}, version: `V${version}` };
}

/** @internal The columns of a file that its statistics are about. */
export function indexedFields(schema: HudiStruct, columns: readonly string[], version: StatsVersion): HudiField[] {
  const stored = withMetaFields(schema);
  return columns.flatMap((name) => {
    const field = fieldOf(stored, name);
    return field && isIndexable(field.type, version) ? [field] : [];
  });
}

/** Position in Java's `ValueType`, and what else its reader needs. */
function valueType(type: HudiType): NonNullable<ColumnStats['valueType']> {
  if (typeof type === 'object' && type.type === 'decimal') {return { ordinal: 10, info: `${type.precision},${type.scale}` };}
  const ordinals: Readonly<Record<string, number>> = {
    boolean: 2, int: 3, long: 4, float: 5, double: 6, string: 7, uuid: 7, binary: 8, fixed: 9, date: 12, time_millis: 13, time_micros: 14,
    timestamp_millis: 15, timestamp: 16, timestamp_ntz_millis: 18, timestamp_ntz: 19,
  };
  return { ordinal: ordinals[kindOf(type)] as number, info: null };
}

function wrap(value: unknown, type: HudiType, version: StatsVersion): StatValue | null {
  if (value === undefined) {return null;}
  if (typeof type === 'object') {
    if (type.type !== 'decimal') {return { type: 'bytes', value };}
    return version === 2 ? { type: 'bytes', value: encodeUnscaledMinimal(value as bigint) }
      : { type: 'decimal', value: encodeUnscaledMinimal(rescale(value as bigint, type.scale, oldDecimal.scale)) };
  }
  switch (type) {
    case 'boolean': case 'int': case 'float': case 'double': case 'string': return { type, value };
    case 'uuid': return { type: 'string', value };
    case 'binary': return { type: 'bytes', value };
    case 'date': return { type: version === 2 ? 'int' : 'date', value };
    case 'time_millis': return { type: 'int', value };
    default: return { type: 'long', value };
  }
}

/** @internal Statistics of one column of a file or partition. */
export function toColumnStats(
  file: string, { name, type }: HudiField, { min, max, values, nulls, bytes, uncompressedBytes }: ColumnSummary, version: StatsVersion, tight = false,
): ColumnStats {
  return {
    file, column: name, min: wrap(min, type, version), max: wrap(max, type, version), values, nulls, size: bytes, plainSize: uncompressedBytes,
    deleted: false, tight, ...(version === 2 && { valueType: valueType(type) }),
  };
}

/** @internal What stored statistics say. Undefined when they leave out something. */
export function fromColumnStats({ type }: HudiField, stats: ColumnStats): ColumnSummary | undefined {
  const { values, nulls, size, plainSize } = stats;
  const range = values === nulls ? undefined : statsRange(stats, type);
  if (values !== nulls && !range) {return undefined;}
  return { min: range?.min, max: range?.max, values, nulls, bytes: size, uncompressedBytes: plainSize };
}

/** @internal Takes the statistics of a file or partition away. */
export function droppedStats(file: string, column: string): ColumnStats {
  return { file, column, min: null, max: null, values: 0, nulls: 0, size: 0, plainSize: 0, deleted: true, tight: false };
}

/** @internal What some or all rows hold in a column. For log files, whose columns have no footer. */
export function summarizeColumn({ type }: HudiField, values: ColumnVector, rows?: ArrayLike<number>): ColumnSummary {
  const compare = comparator(type);
  const count = rows ? rows.length : values.length;
  let [min, max]: [unknown, unknown] = [undefined, undefined];
  let nulls = 0;
  for (let index = 0; index < count; index++) {
    const value = values[rows ? rows[index] as number : index];
    if (value === null || value === undefined) {nulls++; continue;}
    if (min === undefined || compare(value, min) < 0) {min = value;}
    if (max === undefined || compare(value, max) > 0) {max = value;}
  }
  return { min, max, nulls, values: count, bytes: 0, uncompressedBytes: 0 };
}

/** @internal What the columns of two sets of rows hold together. */
export function joinSummaries({ type }: HudiField, left: ColumnSummary, right: ColumnSummary): ColumnSummary {
  const compare = comparator(type);
  const pick = (a: unknown, b: unknown, sign: 1 | -1): unknown => a === undefined ? b : b === undefined ? a : compare(a, b) * sign <= 0 ? a : b;
  return {
    min: pick(left.min, right.min, 1), max: pick(left.max, right.max, -1), nulls: left.nulls + right.nulls, values: left.values + right.values,
    bytes: left.bytes + right.bytes, uncompressedBytes: left.uncompressedBytes + right.uncompressedBytes,
  };
}

/** @internal Whether bounds of a column can be put together with older ones. Changes of its type can leave some that differ. */
export function isComparable({ name, type }: HudiField, older: ColumnStats, version: StatsVersion): boolean {
  const known = older.min ?? older.max;
  const sample = unknownSummary(type);
  if (!known || !sample) {return true;}
  const own = toColumnStats('', { name, type, nullable: true }, sample, version);
  return known.type === own.min?.type && older.valueType?.ordinal === own.valueType?.ordinal && older.valueType?.info === own.valueType?.info;
}
