import { corrupt, invalid } from './errors.js';

/** Types without parameters. Timestamps count microseconds unless the name says milliseconds. */
export type HudiPrimitive =
  | 'boolean' | 'int' | 'long' | 'float' | 'double' | 'string' | 'binary' | 'date'
  | 'timestamp' | 'timestamp_millis' | 'timestamp_ntz' | 'timestamp_ntz_millis'
  | 'time_millis' | 'time_micros' | 'uuid' | 'variant' | 'blob' | 'null';

export interface HudiDecimal {
  readonly type: 'decimal';
  readonly precision: number;
  readonly scale: number;
  /** Bytes per value when the type is stored at a fixed width. */
  readonly size?: number;
  /** Full Avro name of the fixed type. */
  readonly name?: string;
}

export interface HudiFixed {
  readonly type: 'fixed';
  readonly size: number;
  readonly name?: string;
}

export interface HudiEnum {
  readonly type: 'enum';
  readonly symbols: readonly string[];
  readonly name?: string;
}

export interface HudiVector {
  readonly type: 'vector';
  readonly dimension: number;
  readonly element: 'float' | 'double' | 'int8';
  readonly name?: string;
}

export interface HudiArray {
  readonly type: 'array';
  readonly element: HudiType;
  readonly elementNullable: boolean;
  /** @internal Stored Avro unions put null second. */
  readonly nullLast?: boolean;
  /** @internal Column id of the elements, in tables that track their columns by id. */
  readonly elementId?: number;
}

/** Keys are always strings. */
export interface HudiMap {
  readonly type: 'map';
  readonly value: HudiType;
  readonly valueNullable: boolean;
  /** @internal Stored Avro unions put null second. */
  readonly nullLast?: boolean;
  /** @internal Column ids of the keys and values, in tables that track their columns by id. */
  readonly keyId?: number;
  /** @internal */
  readonly valueId?: number;
}

export interface HudiField {
  readonly name: string;
  readonly type: HudiType;
  readonly nullable: boolean;
  readonly doc?: string;
  /** Value of rows written before the field existed, in Avro JSON form. */
  readonly default?: unknown;
  /** @internal Stored Avro unions put null second. */
  readonly nullLast?: boolean;
  /** @internal Column id, in tables that track their columns by id. */
  readonly id?: number;
  /** @internal The column's name in the file at hand. Null when the file has another column of this name. */
  readonly stored?: string | null;
}

export interface HudiStruct {
  readonly type: 'struct';
  readonly fields: readonly HudiField[];
  /** Full Avro record name. */
  readonly name?: string;
}

export type HudiNested = HudiArray | HudiMap | HudiStruct;
export type HudiType = HudiPrimitive | HudiDecimal | HudiFixed | HudiEnum | HudiVector | HudiNested;

const blobReference: HudiStruct = { type: 'struct', fields: [
  { name: 'external_path', type: 'string', nullable: false }, { name: 'offset', type: 'long', nullable: true },
  { name: 'length', type: 'long', nullable: true }, { name: 'managed', type: 'boolean', nullable: false },
] };
/** @internal The Avro record that stores a blob. */
export const blobStruct: HudiStruct = { type: 'struct', fields: [
  { name: 'type', type: { type: 'enum', symbols: ['INLINE', 'OUT_OF_LINE'] }, nullable: false },
  { name: 'data', type: 'binary', nullable: true }, { name: 'reference', type: blobReference, nullable: true },
] };

/** @internal A parsed JSON value of an Avro schema. */
export type AvroJson = string | readonly AvroJson[] | { readonly [key: string]: unknown };

export const COMMIT_TIME_FIELD = '_hoodie_commit_time';
export const COMMIT_SEQNO_FIELD = '_hoodie_commit_seqno';
export const RECORD_KEY_FIELD = '_hoodie_record_key';
export const PARTITION_PATH_FIELD = '_hoodie_partition_path';
export const FILE_NAME_FIELD = '_hoodie_file_name';
/** @internal */
export const OPERATION_FIELD = '_hoodie_operation';
/** @internal */
export const IS_DELETED_FIELD = '_hoodie_is_deleted';

/** The five columns Hudi puts in front of every row. */
export const META_FIELDS: readonly string[] = [
  COMMIT_TIME_FIELD, COMMIT_SEQNO_FIELD, RECORD_KEY_FIELD, PARTITION_PATH_FIELD, FILE_NAME_FIELD,
];
const metaFieldSet: ReadonlySet<string> = new Set([...META_FIELDS, OPERATION_FIELD]);

/** @internal */
export function isMetaField(name: string): boolean {
  return metaFieldSet.has(name);
}

function isObject(value: unknown): value is Readonly<Record<string, unknown>> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function fullName(name: unknown, namespace: unknown, enclosing: string): string {
  if (typeof name !== 'string' || name === '') {throw corrupt('An Avro schema has a named type without a name');}
  if (name.includes('.')) {return name;}
  const space = typeof namespace === 'string' ? namespace : enclosing;
  return space ? `${space}.${name}` : name;
}

function namespaceOf(name: string): string {
  const dot = name.lastIndexOf('.');
  return dot < 0 ? '' : name.slice(0, dot);
}

function integer(value: unknown, what: string): number {
  const number = typeof value === 'string' ? Number(value) : value;
  if (typeof number !== 'number' || !Number.isSafeInteger(number)) {throw corrupt(`An Avro schema has an invalid ${what}`);}
  return number;
}

interface ParsedUnion {
  readonly type: HudiType;
  readonly nullable: boolean;
  readonly nullLast: boolean;
}

const avroPrimitives: Readonly<Record<string, HudiPrimitive>> = {
  null: 'null', boolean: 'boolean', int: 'int', long: 'long', float: 'float', double: 'double', string: 'string',
  bytes: 'binary',
};
const intLogical: Readonly<Record<string, HudiPrimitive>> = { date: 'date', 'time-millis': 'time_millis' };
const longLogical: Readonly<Record<string, HudiPrimitive>> = {
  'timestamp-micros': 'timestamp', 'timestamp-millis': 'timestamp_millis',
  'local-timestamp-micros': 'timestamp_ntz', 'local-timestamp-millis': 'timestamp_ntz_millis',
  'time-micros': 'time_micros',
};
const vectorElements: Readonly<Record<string, HudiVector['element']>> = { FLOAT: 'float', DOUBLE: 'double', INT8: 'int8' };

class AvroSchemaParser {
  private readonly named = new Map<string, HudiType>();

  union(schema: unknown, enclosing: string): ParsedUnion {
    if (!Array.isArray(schema)) {return { type: this.type(schema, enclosing), nullable: schema === 'null', nullLast: false };}
    const branches = schema.filter((branch) => branch !== 'null');
    const nullable = branches.length !== schema.length;
    if (branches.length === 0) {return { type: 'null', nullable: true, nullLast: false };}
    if (branches.length > 1) {throw corrupt('An Avro union may only pair one type with null');}
    return { type: this.type(branches[0], enclosing), nullable, nullLast: nullable && schema[0] !== 'null' };
  }

  type(schema: unknown, enclosing: string): HudiType {
    if (typeof schema === 'string') {return this.reference(schema, enclosing);}
    if (Array.isArray(schema)) {return this.union(schema, enclosing).type;}
    if (!isObject(schema)) {throw corrupt('Invalid Avro schema');}
    const { type, logicalType } = schema;
    if (typeof type !== 'string') {return this.type(type, enclosing);}
    switch (type) {
      case 'record': case 'error': return this.record(schema, enclosing);
      case 'enum': return this.register(schema, enclosing, (name) => {
        const { symbols } = schema;
        if (!Array.isArray(symbols) || symbols.some((symbol) => typeof symbol !== 'string')) {
          throw corrupt(`Avro enum ${name} has invalid symbols`);
        }
        return { type: 'enum', symbols: symbols as string[], name };
      });
      case 'fixed': return this.register(schema, enclosing, (name) => this.fixed(schema, name));
      case 'array': {
        const element = this.union(schema.items, enclosing);
        return { type: 'array', element: element.type, elementNullable: element.nullable, ...(element.nullLast && { nullLast: true }) };
      }
      case 'map': {
        const value = this.union(schema.values, enclosing);
        return { type: 'map', value: value.type, valueNullable: value.nullable, ...(value.nullLast && { nullLast: true }) };
      }
      case 'int': return typeof logicalType === 'string' ? intLogical[logicalType] ?? 'int' : 'int';
      case 'long': return typeof logicalType === 'string' ? longLogical[logicalType] ?? 'long' : 'long';
      case 'string': return logicalType === 'uuid' ? 'uuid' : 'string';
      case 'bytes': return logicalType === 'decimal'
        ? { type: 'decimal', precision: integer(schema.precision, 'precision'), scale: integer(schema.scale ?? 0, 'scale') }
        : 'binary';
      default: return this.reference(type, enclosing);
    }
  }

  private reference(name: string, enclosing: string): HudiType {
    const primitive = Object.hasOwn(avroPrimitives, name) ? avroPrimitives[name] : undefined;
    if (primitive) {return primitive;}
    const known = this.named.get(fullName(name, undefined, enclosing)) ?? this.named.get(name);
    if (!known) {throw corrupt(`An Avro schema refers to the unknown type ${name}`);}
    return known;
  }

  private register(
    schema: Readonly<Record<string, unknown>>, enclosing: string, create: (name: string) => HudiType,
  ): HudiType {
    const name = fullName(schema.name, schema.namespace, enclosing);
    const type = create(name);
    this.named.set(name, type);
    return type;
  }

  private fixed(schema: Readonly<Record<string, unknown>>, name: string): HudiType {
    const size = integer(schema.size, 'fixed size');
    if (schema.logicalType === 'decimal') {
      return {
        type: 'decimal', precision: integer(schema.precision, 'precision'), scale: integer(schema.scale ?? 0, 'scale'), size, name,
      };
    }
    if (schema.logicalType === 'vector') {
      const element = vectorElements[typeof schema.elementType === 'string' ? schema.elementType : 'FLOAT'];
      if (!element) {throw corrupt(`Unknown vector element type ${String(schema.elementType)}`);}
      return { type: 'vector', dimension: integer(schema.dimension, 'vector dimension'), element, name };
    }
    return { type: 'fixed', size, name };
  }

  private record(schema: Readonly<Record<string, unknown>>, enclosing: string): HudiType {
    const name = fullName(schema.name, schema.namespace, enclosing);
    if (!Array.isArray(schema.fields)) {throw corrupt(`Avro record ${name} has no fields`);}
    const space = namespaceOf(name);
    const fields: HudiField[] = [];
    const seen = new Set<string>();
    for (const field of schema.fields as unknown[]) {
      if (!isObject(field) || typeof field.name !== 'string') {throw corrupt(`Avro record ${name} has an invalid field`);}
      if (seen.has(field.name)) {throw corrupt(`Avro record ${name} has the field ${field.name} twice`);}
      seen.add(field.name);
      const { type, nullable, nullLast } = this.union(field.type, space);
      fields.push({
        name: field.name, type, nullable,
        ...(typeof field.doc === 'string' && { doc: field.doc }),
        ...(field.default !== undefined && field.default !== null && { default: field.default }),
        ...(nullLast && { nullLast }),
      });
    }
    let type: HudiType = { type: 'struct', fields, name };
    if (schema.logicalType === 'variant') {type = 'variant';}
    if (schema.logicalType === 'blob') {type = 'blob';}
    this.named.set(name, type);
    return type;
  }
}

/** @internal Parses an Avro record schema, given as JSON text or as an already parsed value. */
export function parseAvroSchema(schema: string | object): HudiStruct {
  let json: unknown = schema;
  if (typeof schema === 'string') {
    try {json = JSON.parse(schema);} catch (error) {throw corrupt('A table schema is not valid JSON', error);}
  }
  const type = new AvroSchemaParser().type(json, '');
  if (typeof type === 'string' || type.type !== 'struct') {throw corrupt('A table schema must be an Avro record');}
  return type;
}

/** @internal Smallest fixed width that holds a decimal, as Spark and Parquet size it. */
export function decimalWidth(precision: number): number {
  let size = 1;
  while (2n ** BigInt(8 * size - 1) - 1n < 10n ** BigInt(precision) - 1n) {size++;}
  return size;
}

/** @internal */
export function vectorBytes(type: HudiVector): number {
  return type.dimension * ({ float: 4, double: 8, int8: 1 })[type.element];
}

function named(kind: string, name: string): Record<string, unknown> {
  const space = namespaceOf(name);
  return space
    ? { type: kind, name: name.slice(space.length + 1), namespace: space }
    : { type: kind, name };
}

const nullable = (type: AvroJson, last = false): AvroJson => last ? [type, 'null'] : ['null', type];

const primitiveJson: Readonly<Record<Exclude<HudiPrimitive, 'variant' | 'blob'>, AvroJson>> = {
  null: 'null', boolean: 'boolean', int: 'int', long: 'long', float: 'float', double: 'double', string: 'string',
  binary: 'bytes',
  date: { type: 'int', logicalType: 'date' },
  timestamp: { type: 'long', logicalType: 'timestamp-micros' },
  timestamp_millis: { type: 'long', logicalType: 'timestamp-millis' },
  timestamp_ntz: { type: 'long', logicalType: 'local-timestamp-micros' },
  timestamp_ntz_millis: { type: 'long', logicalType: 'local-timestamp-millis' },
  time_millis: { type: 'int', logicalType: 'time-millis' },
  time_micros: { type: 'long', logicalType: 'time-micros' },
  uuid: { type: 'string', logicalType: 'uuid' },
};

class AvroSchemaPrinter {
  private readonly defined = new Set<string>();

  /** `path` names a type that has no name of its own: the enclosing record's name plus the field's name. */
  type(type: HudiType, path: string): AvroJson {
    if (typeof type === 'string') {
      if (type === 'variant') {return this.variant(`${path}`);}
      return type === 'blob' ? this.blob(path) : primitiveJson[type];
    }
    switch (type.type) {
      case 'decimal': {
        const logical = { logicalType: 'decimal', precision: type.precision, scale: type.scale };
        if (type.size === undefined) {return { type: 'bytes', ...logical };}
        return this.once(type.name ?? `${path}.fixed`, (name) => ({ ...named('fixed', name), size: type.size, ...logical }));
      }
      case 'fixed': return this.once(type.name ?? `${path}.fixed`, (name) => ({ ...named('fixed', name), size: type.size }));
      case 'enum': return this.once(type.name ?? path, (name) => ({ ...named('enum', name), symbols: type.symbols }));
      case 'vector': {
        const element = type.element.toUpperCase();
        return this.once(type.name ?? `${path}.vector_${type.element}_${type.dimension}`, (name) => ({
          ...named('fixed', name), size: vectorBytes(type), logicalType: 'vector', dimension: type.dimension,
          elementType: element, storageBacking: 'FIXED_BYTES',
        }));
      }
      case 'array': {
        const items = this.type(type.element, path);
        return { type: 'array', items: type.elementNullable && type.element !== 'null' ? nullable(items, type.nullLast) : items };
      }
      case 'map': {
        const values = this.type(type.value, path);
        return { type: 'map', values: type.valueNullable && type.value !== 'null' ? nullable(values, type.nullLast) : values };
      }
      case 'struct': return this.once(type.name ?? path, (name) => ({
        ...named('record', name), fields: type.fields.map((field) => this.field(field, name)),
      }));
    }
  }

  private field(field: HudiField, record: string): AvroJson {
    const json = this.type(field.type, `${record}.${field.name}`);
    const base = { name: field.name, ...(field.doc !== undefined && { doc: field.doc }) };
    if (!field.nullable || field.type === 'null') {
      return { ...base, type: json, ...(field.default !== undefined && { default: field.default }) };
    }
    // Avro wants the default's type first in the union.
    if (field.default !== undefined) {return { ...base, type: nullable(json, true), default: field.default };}
    if (field.nullLast) {return { ...base, type: nullable(json, true) };}
    return { ...base, type: nullable(json), default: null };
  }

  private once(name: string, create: (name: string) => AvroJson): AvroJson {
    if (this.defined.has(name)) {return name;}
    this.defined.add(name);
    return create(name);
  }

  private variant(path: string): AvroJson {
    return this.once(path, (name) => ({
      ...named('record', name), logicalType: 'variant',
      fields: [
        { name: 'metadata', type: 'bytes', doc: 'Variant metadata component' },
        { name: 'value', type: 'bytes', doc: 'Variant value component' },
      ],
    }));
  }

  private blob(path: string): AvroJson {
    return this.once(path, (name) => ({
      ...named('record', name), logicalType: 'blob',
      fields: [
        { name: 'type', type: this.once(`${name}.blob_storage_type`, (own) => ({ ...named('enum', own), symbols: ['INLINE', 'OUT_OF_LINE'] })) },
        { name: 'data', type: nullable('bytes'), default: null },
        {
          name: 'reference', default: null,
          type: nullable(this.once(`${name}.reference`, (own) => ({
            ...named('record', own),
            fields: [
              { name: 'external_path', type: 'string' }, { name: 'offset', type: nullable('long') },
              { name: 'length', type: nullable('long') }, { name: 'managed', type: 'boolean' },
            ],
          }))),
        },
      ],
    }));
  }
}

/** @internal Parsed Avro JSON of a table schema. */
export function toAvroJson(schema: HudiStruct, name = schema.name ?? 'hoodie_record'): AvroJson {
  return new AvroSchemaPrinter().type({ ...schema, name }, name);
}

/** @internal Avro JSON text of a table schema. */
export function printAvroSchema(schema: HudiStruct, name?: string): string {
  return JSON.stringify(toAvroJson(schema, name));
}

const metaStructFields: readonly HudiField[] = META_FIELDS.map((name) => ({ name, type: 'string', nullable: true, doc: '' }));

/** @internal The schema with Hudi's five columns in front, and `_hoodie_operation` when asked for. */
export function withMetaFields(schema: HudiStruct, operation = false): HudiStruct {
  const own = schema.fields.filter(({ name }) => !isMetaField(name));
  const extra: HudiField[] = operation ? [{ name: OPERATION_FIELD, type: 'string', nullable: true, doc: '' }] : [];
  return { ...schema, fields: [...metaStructFields, ...extra, ...own] };
}

/** @internal */
export function withoutMetaFields(schema: HudiStruct): HudiStruct {
  if (!schema.fields.some(({ name }) => isMetaField(name))) {return schema;}
  return { ...schema, fields: schema.fields.filter(({ name }) => !isMetaField(name)) };
}

/** @internal */
export function fieldOf(schema: HudiStruct, name: string): HudiField | undefined {
  return schema.fields.find((field) => field.name === name);
}

/** @internal The column of a stored schema that holds a wanted column. */
export function storedField(schema: HudiStruct, { name, stored = name }: HudiField): HudiField | undefined {
  return stored === null ? undefined : fieldOf(schema, stored);
}

/** @internal Follows a dotted path into structs. The whole path as one name wins. */
export function nestedField(schema: HudiStruct, path: string): HudiField | undefined {
  const direct = fieldOf(schema, path);
  if (direct) {return direct;}
  let current: HudiStruct = schema;
  let nullable = false;
  const parts = path.split('.');
  for (const [index, part] of parts.entries()) {
    const field = fieldOf(current, part);
    if (!field) {return undefined;}
    nullable ||= field.nullable;
    if (index === parts.length - 1) {return { ...field, nullable };}
    if (typeof field.type === 'string' || field.type.type !== 'struct') {return undefined;}
    current = field.type;
  }
  return undefined;
}

/** @internal */
export function kindOf(type: HudiType): string {
  return typeof type === 'string' ? type : type.type;
}

/** @internal Whether two types hold the same values. Names, docs, defaults and stored widths do not count. */
export function sameType(left: HudiType, right: HudiType): boolean {
  if (left === right) {return true;}
  if (typeof left === 'string' || typeof right === 'string' || left.type !== right.type) {return false;}
  switch (left.type) {
    case 'decimal': return right.type === 'decimal' && left.precision === right.precision && left.scale === right.scale;
    case 'fixed': return right.type === 'fixed' && left.size === right.size;
    case 'enum': return right.type === 'enum' && left.symbols.join('\0') === right.symbols.join('\0');
    case 'vector': return right.type === 'vector' && left.dimension === right.dimension && left.element === right.element;
    case 'array': return right.type === 'array' && sameType(left.element, right.element);
    case 'map': return right.type === 'map' && sameType(left.value, right.value);
    case 'struct': return right.type === 'struct' && left.fields.length === right.fields.length
      && left.fields.every((field, index) => {
        const other = right.fields[index];
        return other !== undefined && field.name === other.name && field.stored === other.stored && sameType(field.type, other.type);
      });
  }
}

/** Describes a type in one line, such as `struct<id:string,tags:array<string>>`. */
export function describeType(type: HudiType): string {
  if (typeof type === 'string') {return type;}
  switch (type.type) {
    case 'decimal': return `decimal(${type.precision},${type.scale})`;
    case 'fixed': return `fixed(${type.size})`;
    case 'enum': return `enum(${type.symbols.join(',')})`;
    case 'vector': return `vector(${type.dimension},${type.element})`;
    case 'array': return `array<${describeType(type.element)}>`;
    case 'map': return `map<string,${describeType(type.value)}>`;
    case 'struct': return `struct<${type.fields.map((field) => `${field.name}:${describeType(field.type)}`).join(',')}>`;
  }
}

/** @internal Selects top-level columns in the given order. */
export function selectFields(schema: HudiStruct, names: readonly string[]): HudiStruct {
  return {
    ...schema,
    fields: names.map((name) => {
      const field = fieldOf(schema, name);
      if (!field) {throw invalid(`The table has no column ${JSON.stringify(name)}`);}
      return field;
    }),
  };
}
