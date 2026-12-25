import { invalid } from './errors.js';
import { decimalWidth, isMetaField } from './schema.js';
import type {
  HudiArray, HudiDecimal, HudiEnum, HudiField, HudiFixed, HudiMap, HudiPrimitive, HudiStruct, HudiType, HudiVector,
} from './schema.js';
import { isRecord } from './text.js';

/** Any row, for tables opened without a schema. */
export type Row = Record<string, unknown>;

/** A value of a variant column, such as parsed JSON. */
export type VariantValue = unknown;

/** A value of a blob column: the bytes themselves, or where to find them. */
export interface HudiBlob {
  readonly data: Uint8Array | null;
  readonly reference: {
    readonly path: string;
    readonly offset: bigint | null;
    readonly length: bigint | null;
    /** True when Hudi owns the file and may clean it up. */
    readonly managed: boolean;
  } | null;
}

declare const schemaRow: unique symbol;
declare const schemaWriteRow: unique symbol;
declare const nodeInput: unique symbol;

/** A schema that carries the types of the rows it reads and writes. */
export interface TypedSchema<Value extends object, Input extends object = Value> extends HudiStruct {
  readonly [schemaRow]: Value;
  readonly [schemaWriteRow]: Input;
}

/** The type of a column. {@link s} makes them. */
export class SchemaNode<Value, Nullable extends boolean, Input = Value> {
  declare readonly [nodeInput]: Input;

  constructor(readonly hudiType: HudiType, readonly isNullable: Nullable, readonly comment?: string) {}

  /** Lets the column hold null, and lets rows leave it out. */
  nullable(): SchemaNode<Value | null, true, Input | null> {
    return new SchemaNode(this.hudiType, true, this.comment);
  }

  /** Adds a comment, which Hudi keeps with the column. */
  doc(comment: string): SchemaNode<Value, Nullable, Input> {
    return new SchemaNode<Value, Nullable, Input>(this.hudiType, this.isNullable, comment);
  }
}

/** Column types by name. */
export type Builders = Readonly<Record<string, SchemaNode<unknown, boolean>>>;
type ValueOf<B> = B extends SchemaNode<infer Value, boolean, unknown> ? Value : never;
type InputOf<B> = B extends SchemaNode<unknown, boolean, infer Input> ? Input : never;
type Flat<T> = { [K in keyof T]: T[K] };
export type BuilderRow<F extends Builders> = { [K in keyof F]: ValueOf<F[K]> };
export type BuilderWriteRow<F extends Builders> = Flat<
  { [K in keyof F as F[K]['isNullable'] extends true ? never : K]: InputOf<F[K]> }
  & { [K in keyof F as F[K]['isNullable'] extends true ? K : never]?: InputOf<F[K]> | undefined }
>;

export class StructBuilder<F extends Builders> extends SchemaNode<BuilderRow<F>, false, BuilderWriteRow<F>>
  implements TypedSchema<BuilderRow<F>, BuilderWriteRow<F>> {
  readonly type = 'struct';
  readonly fields: readonly HudiField[];
  declare readonly [schemaRow]: BuilderRow<F>;
  declare readonly [schemaWriteRow]: BuilderWriteRow<F>;

  constructor(builders: F) {
    const fields = Object.entries(builders).map(([name, { hudiType, isNullable, comment }]): HudiField => ({
      name, type: hudiType, nullable: isNullable, ...(comment !== undefined && { doc: comment }),
    }));
    super({ type: 'struct', fields }, false);
    this.fields = fields;
  }
}

type PrimitiveValue<T extends HudiPrimitive> = T extends 'string' | 'uuid' | 'date' ? string
  : T extends 'long' | 'timestamp' | 'timestamp_millis' | 'timestamp_ntz' | 'timestamp_ntz_millis' | 'time_millis' | 'time_micros' ? bigint
    : T extends 'int' | 'float' | 'double' ? number
      : T extends 'boolean' ? boolean
        : T extends 'binary' ? Uint8Array
          : T extends 'variant' ? VariantValue
            : T extends 'blob' ? HudiBlob : null;
type TimestampInput = bigint | string | Date;
type PrimitiveInput<T extends HudiPrimitive> = T extends 'long' ? bigint | number
  : T extends 'timestamp' | 'timestamp_millis' ? TimestampInput
    : T extends 'timestamp_ntz' | 'timestamp_ntz_millis' | 'time_millis' | 'time_micros' ? bigint | string
      : T extends 'date' ? string | Date
        : T extends 'blob' ? Uint8Array | HudiBlob : PrimitiveValue<T>;
type DecimalInput = string | number | bigint;
type VectorValue<T extends HudiVector> = T['element'] extends 'float' ? Float32Array
  : T['element'] extends 'double' ? Float64Array : T['element'] extends 'int8' ? Int8Array : Float32Array | Float64Array | Int8Array;
type MapInput<Value> = ReadonlyMap<string, Value> | Readonly<Record<string, Value>>;
type OrNull<Value, Nullable> = Nullable extends true ? Value | null : Value;

type ValueOfType<T extends HudiType> = T extends HudiPrimitive ? PrimitiveValue<T>
  : T extends HudiDecimal ? string
    : T extends HudiFixed ? Uint8Array
      : T extends HudiEnum ? T['symbols'][number]
        : T extends HudiVector ? VectorValue<T>
          : T extends HudiStruct ? HudiRow<T>
            : T extends HudiArray ? OrNull<ValueOfType<T['element']>, T['elementNullable']>[]
              : T extends HudiMap ? Map<string, OrNull<ValueOfType<T['value']>, T['valueNullable']>> : never;
type InputOfType<T extends HudiType> = T extends HudiPrimitive ? PrimitiveInput<T>
  : T extends HudiDecimal ? DecimalInput
    : T extends HudiVector ? ArrayLike<number>
      : T extends HudiStruct ? HudiWriteRow<T>
        : T extends HudiArray ? readonly OrNull<InputOfType<T['element']>, T['elementNullable']>[]
          : T extends HudiMap ? MapInput<OrNull<InputOfType<T['value']>, T['valueNullable']>> : ValueOfType<T>;

/** The rows that a table with this schema returns. */
export type HudiRow<S extends HudiStruct> = S extends TypedSchema<infer Value, Row> ? Value
  : string extends S['fields'][number]['name'] ? Row
    : { [F in S['fields'][number] as F['name']]: OrNull<ValueOfType<F['type']>, F['nullable']> };

/** The rows that a table with this schema takes. Nullable columns may be left out. */
export type HudiWriteRow<S extends HudiStruct> = S extends TypedSchema<Row, infer Input> ? Input
  : string extends S['fields'][number]['name'] ? Row
    : Flat<
      { [F in S['fields'][number] as F['nullable'] extends true ? never : F['name']]: InputOfType<F['type']> }
      & { [F in S['fields'][number] as F['nullable'] extends true ? F['name'] : never]?: InputOfType<F['type']> | null | undefined }
    >;

type InferredValue<Value> = Value extends Date | bigint ? bigint
  : Value extends string | number | boolean | Uint8Array ? Widen<Value>
    : Value extends ReadonlyMap<string, infer Entry> ? Map<string, InferredValue<Entry>>
      : Value extends readonly (infer Entry)[] ? InferredValue<Entry>[]
        : Value extends null | undefined ? null
          : Value extends object ? InferredRow<Value> : never;
type Widen<Value> = Value extends string ? string : Value extends number ? number | bigint : Value extends boolean ? boolean : Uint8Array;
type InferredInput<Value> = Value extends Date ? TimestampInput
  : Value extends bigint ? bigint | number
    : Value extends string | number | boolean | Uint8Array ? Widen<Value>
      : Value extends ReadonlyMap<string, infer Entry> ? MapInput<InferredInput<Entry>>
        : Value extends readonly (infer Entry)[] ? readonly InferredInput<Entry>[]
          : Value extends null | undefined ? Value
            : Value extends object ? InferredInputRow<Value> : never;
type SampleKeys<Value> = Value extends object ? keyof Value : never;
type SampleValue<Value, Key extends PropertyKey> = Value extends object ? Key extends keyof Value ? Value[Key] : undefined : never;
type HasNull<Value, Key extends PropertyKey> = Extract<SampleValue<Value, Key>, null | undefined> extends never ? false : true;
type InferredRow<Value extends object> = {
  [Key in SampleKeys<Value>]: InferredValue<Exclude<SampleValue<Value, Key>, null | undefined>> | (HasNull<Value, Key> extends true ? null : never)
};
type InferredInputRow<Value extends object> = Flat<
  { [Key in SampleKeys<Value> as HasNull<Value, Key> extends true ? never : Key]: InferredInput<SampleValue<Value, Key>> }
  & { [Key in SampleKeys<Value> as HasNull<Value, Key> extends true ? Key : never]?: InferredInput<SampleValue<Value, Key>> | null | undefined }
>;

const maxInt = 2 ** 31;

function inferType(values: readonly unknown[], column: string): { type: HudiType; nullable: boolean } {
  const present = values.filter((value) => value !== null && value !== undefined);
  const nullable = present.length !== values.length;
  const every = (test: (value: unknown) => boolean): boolean => present.every(test);
  if (present.length === 0) {throw invalid(`Column ${column} has no value to infer a type from. Pass a schema`);}
  if (every((value) => typeof value === 'number')) {
    const whole = every(Number.isSafeInteger);
    if (!whole) {return { type: 'double', nullable };}
    return { type: every((value) => Number(value) >= -maxInt && Number(value) < maxInt) ? 'int' : 'long', nullable };
  }
  if (every((value) => typeof value === 'bigint')) {return { type: 'long', nullable };}
  if (every((value) => typeof value === 'string')) {return { type: 'string', nullable };}
  if (every((value) => typeof value === 'boolean')) {return { type: 'boolean', nullable };}
  if (every((value) => value instanceof Date)) {return { type: 'timestamp', nullable };}
  if (every((value) => value instanceof Uint8Array)) {return { type: 'binary', nullable };}
  if (every(Array.isArray)) {
    const element = inferType(present.flatMap((value) => value as unknown[]), `${column}[]`);
    return { type: { type: 'array', element: element.type, elementNullable: element.nullable }, nullable };
  }
  if (every((value) => value instanceof Map)) {
    const entries = present.flatMap((value) => [...value as Map<unknown, unknown>]);
    if (entries.some(([key]) => typeof key !== 'string')) {throw invalid(`The map in column ${column} has a key that is not a string`);}
    const value = inferType(entries.map(([, item]) => item), `${column}{}`);
    return { type: { type: 'map', value: value.type, valueNullable: value.nullable }, nullable };
  }
  if (every(isRecord)) {return { type: { type: 'struct', fields: inferFields(present as Row[], `${column}.`) }, nullable };}
  throw invalid(`Column ${column} mixes types or holds a value without a matching column type`);
}

function inferFields(rows: readonly Row[], prefix = ''): HudiField[] {
  const names = new Set(rows.flatMap((row) => Object.keys(row)));
  return [...names].map((name) => ({ name, ...inferType(rows.map((row) => Object.hasOwn(row, name) ? row[name] : undefined), prefix + name) }));
}

/** Derives a schema from sample rows. Whole numbers become `int` or `long`, a `Date` becomes a timestamp. */
export function inferSchema<const Rows extends readonly Row[]>(
  rows: Rows,
): TypedSchema<InferredRow<Rows[number]>, InferredInputRow<Rows[number]>> {
  if (rows.length === 0) {throw invalid('Inferring a schema takes at least one row');}
  if (!rows.every(isRecord)) {throw invalid('Inferring a schema takes plain row objects');}
  const schema: HudiStruct = { type: 'struct', fields: inferFields(rows) };
  return schema as TypedSchema<InferredRow<Rows[number]>, InferredInputRow<Rows[number]>>;
}

function decimal(precision: number, scale = 0): SchemaNode<string, false, DecimalInput> {
  // Spark stores them in a fixed width, and rewrites values of other types only into those.
  const isValid = Number.isInteger(precision) && precision >= 1 && precision <= 38;
  return new SchemaNode<string, false, DecimalInput>({ type: 'decimal', precision, scale, ...(isValid && { size: decimalWidth(precision) }) }, false);
}

function vector(dimension: number): SchemaNode<Float32Array, false, ArrayLike<number>>;
function vector<const Element extends HudiVector['element']>(
  dimension: number, element: Element,
): SchemaNode<VectorValue<HudiVector & { readonly element: Element }>, false, ArrayLike<number>>;
function vector(dimension: number, element: HudiVector['element'] = 'float'): SchemaNode<unknown, false, ArrayLike<number>> {
  return new SchemaNode<unknown, false, ArrayLike<number>>({ type: 'vector', dimension, element }, false);
}

/**
 * Builds schemas. Columns are required until `.nullable()` is added.
 *
 * ```ts
 * const schema = s.struct({ id: s.string(), fare: s.decimal(10, 2), tags: s.array(s.string()).nullable() });
 * ```
 */
export const s = {
  string: () => new SchemaNode<string, false>('string', false),
  boolean: () => new SchemaNode<boolean, false>('boolean', false),
  integer: () => new SchemaNode<number, false>('int', false),
  long: () => new SchemaNode<bigint, false, bigint | number>('long', false),
  float: () => new SchemaNode<number, false>('float', false),
  double: () => new SchemaNode<number, false>('double', false),
  binary: () => new SchemaNode<Uint8Array, false>('binary', false),
  /** A day, read as `YYYY-MM-DD`. */
  date: () => new SchemaNode<string, false, string | Date>('date', false),
  /** A point in time, read as microseconds since 1970 in a bigint. */
  timestamp: () => new SchemaNode<bigint, false, TimestampInput>('timestamp', false),
  /** A timestamp that is stored in milliseconds. It reads as microseconds, like every other one. */
  timestampMillis: () => new SchemaNode<bigint, false, TimestampInput>('timestamp_millis', false),
  /** A date and time without a zone, read as microseconds since 1970 in a bigint. */
  timestampNtz: () => new SchemaNode<bigint, false, bigint | string>('timestamp_ntz', false),
  timestampNtzMillis: () => new SchemaNode<bigint, false, bigint | string>('timestamp_ntz_millis', false),
  /** A time of day, read as microseconds since midnight in a bigint. */
  time: () => new SchemaNode<bigint, false, bigint | string>('time_micros', false),
  uuid: () => new SchemaNode<string, false>('uuid', false),
  /** An exact number, read as text such as `12.50`. */
  decimal,
  /** Bytes of one length. */
  fixed: (size: number) => new SchemaNode<Uint8Array, false>({ type: 'fixed', size }, false),
  /** Numbers of one count, such as an embedding. */
  vector,
  /** Any JSON-like value. */
  variant: () => new SchemaNode<VariantValue, false>('variant', false),
  /** Large bytes, held in the row or in a file of their own. */
  blob: () => new SchemaNode<HudiBlob, false, Uint8Array | HudiBlob>('blob', false),
  array: <Value, Nullable extends boolean, Input>(element: SchemaNode<Value, Nullable, Input>) =>
    new SchemaNode<Value[], false, readonly Input[]>({ type: 'array', element: element.hudiType, elementNullable: element.isNullable }, false),
  /** A map from strings to values of one type. */
  map: <Value, Nullable extends boolean, Input>(value: SchemaNode<Value, Nullable, Input>) =>
    new SchemaNode<Map<string, Value>, false, MapInput<Input>>({ type: 'map', value: value.hudiType, valueNullable: value.isNullable }, false),
  struct: <const F extends Builders>(fields: F) => new StructBuilder(fields),
} as const;

const namePattern = /^[A-Za-z_][A-Za-z0-9_]*$/u;

function checkCount(value: number, from: number, to: number, what: string, path: string): void {
  if (!Number.isInteger(value) || value < from || value > to) {throw invalid(`Column ${path} needs ${what} from ${from} to ${to}`);}
}

function checkType(type: HudiType, path: string): void {
  if (typeof type === 'string') {
    if (type === 'null') {throw invalid(`Column ${path} needs a type`);}
    return;
  }
  switch (type.type) {
    case 'decimal':
      checkCount(type.precision, 1, 38, 'a precision', path);
      checkCount(type.scale, 0, type.precision, 'a scale', path);
      return;
    case 'fixed': checkCount(type.size, 1, 1 << 28, 'a size', path); return;
    case 'vector': checkCount(type.dimension, 1, 1 << 24, 'a dimension', path); return;
    case 'enum':
      if (type.symbols.length === 0 || new Set(type.symbols).size !== type.symbols.length) {throw invalid(`Column ${path} has invalid enum symbols`);}
      return;
    case 'array': checkType(type.element, `${path}[]`); return;
    case 'map': checkType(type.value, `${path}{}`); return;
    case 'struct': checkFields(type.fields, `${path}.`);
  }
}

function checkFields(fields: readonly HudiField[], prefix: string): void {
  if (fields.length === 0) {throw invalid(prefix ? `Column ${prefix.slice(0, -1)} has no fields` : 'A table needs at least one column');}
  const seen = new Set<string>();
  for (const { name, type } of fields) {
    if (!namePattern.test(name)) {
      throw invalid(`Invalid column name ${JSON.stringify(prefix + name)}: names take letters, digits and underscores and start with a letter or underscore`);
    }
    // Spark and Hive look columns up without regard to case.
    const folded = name.toLowerCase();
    if (seen.has(folded)) {throw invalid(`The column ${prefix}${name} is there twice`);}
    seen.add(folded);
    checkType(type, prefix + name);
  }
}

/** @internal Checks a schema that is about to be written. */
export function checkSchema(schema: HudiStruct): void {
  checkFields(schema.fields, '');
  const meta = schema.fields.find(({ name }) => isMetaField(name));
  if (meta) {throw invalid(`The column name ${meta.name} belongs to Hudi`);}
}
