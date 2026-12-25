import { commitMetadata } from './commit-metadata.js';
import { corrupt, invalid } from './errors.js';
import { cachedSchema } from './log-format.js';
import { fieldOf, isMetaField, storedField, withMetaFields } from './schema.js';
import type { HudiField, HudiStruct, HudiType } from './schema.js';
import { decodeUtf8, isRecord } from './text.js';
import type { Timeline } from './timeline.js';

/** The commit metadata entry that holds the schema with column ids. */
export const EVOLVED_SCHEMA_KEY = 'latest_schema';
/** @internal */
export const SCHEMA_FOLDER = '.hoodie/.schema';

/** @internal A schema whose columns have ids that stay the same through renames and moves. */
export interface EvolvedSchema extends HudiStruct {
  /** The instant that introduced it. */
  readonly version: string;
  /** The highest id given out so far. Ids of dropped columns are not used again. */
  readonly maxId: number;
}

const variantIds = { metadata: -1, value: -2 } as const;

const primitives: Readonly<Record<string, HudiType>> = {
  boolean: 'boolean', int: 'int', long: 'long', float: 'float', double: 'double', date: 'date', time: 'time_micros',
  'time-millis': 'time_millis', time_millis: 'time_millis', timestamp: 'timestamp', 'timestamp-millis': 'timestamp_millis',
  timestamp_millis: 'timestamp_millis', 'local-timestamp-micros': 'timestamp_ntz', local_timestamp_micros: 'timestamp_ntz',
  'local-timestamp-millis': 'timestamp_ntz_millis', local_timestamp_millis: 'timestamp_ntz_millis', string: 'string', uuid: 'uuid',
  binary: 'binary',
};
const primitiveNames: Readonly<Record<string, string>> = {
  time_micros: 'time', time_millis: 'time-millis', timestamp_millis: 'timestamp-millis', timestamp_ntz: 'local-timestamp-micros',
  timestamp_ntz_millis: 'local-timestamp-millis',
};

function parseTypeName(text: string): HudiType {
  const name = text.toLowerCase();
  const known = Object.hasOwn(primitives, name) ? primitives[name] : undefined;
  if (known) {return known;}
  const [, kind, first = '', second = '', width] = /^(fixed|decimal(?:_bytes|_fixed)?)[[(](\d+)(?:,\s*(\d+)\))?(?:\[(\d+))?\]?$/u.exec(name) ?? [];
  if (kind === 'fixed') {return { type: 'fixed', size: Number(first) };}
  if (kind) {return { type: 'decimal', precision: Number(first), scale: Number(second), ...(width !== undefined && { size: Number(width) }) };}
  const [, dimension, element] = /^vector\[(\d+),\s*(\w+)/u.exec(name) ?? [];
  if (dimension && (element === 'float' || element === 'double' || element === 'int8')) {
    return { type: 'vector', dimension: Number(dimension), element };
  }
  throw corrupt(`A schema has the unknown type ${text}`);
}

const idOf = (value: unknown): number => {
  if (typeof value !== 'number' || !Number.isSafeInteger(value)) {throw corrupt('A schema has a column without an id');}
  return value;
};

function parseType(json: unknown): HudiType {
  if (typeof json === 'string') {return parseTypeName(json);}
  if (!isRecord(json)) {throw corrupt('Invalid schema');}
  if (json.type === 'array') {
    return { type: 'array', element: parseType(json.element), elementNullable: json.element_optional === true, elementId: idOf(json.element_id) };
  }
  if (json.type === 'map') {
    return {
      type: 'map', value: parseType(json.value), valueNullable: json.value_optional === true, keyId: idOf(json.key_id), valueId: idOf(json.value_id),
    };
  }
  if (json.type !== 'record' || !Array.isArray(json.fields)) {throw corrupt('Invalid schema');}
  const fields = json.fields.map((field: unknown): HudiField => {
    if (!isRecord(field) || typeof field.name !== 'string') {throw corrupt('A schema has an invalid column');}
    return {
      name: field.name, type: parseType(field.type), nullable: field.optional === true, id: idOf(field.id),
      ...(typeof field.doc === 'string' && { doc: field.doc }),
    };
  });
  if (fields.length === 2 && fields.every(({ name, id }) => id === variantIds[name as keyof typeof variantIds])) {return 'variant';}
  return { type: 'struct', fields };
}

function highestId(type: HudiType): number {
  if (typeof type === 'string') {return -1;}
  switch (type.type) {
    case 'array': return Math.max(type.elementId ?? -1, highestId(type.element));
    case 'map': return Math.max(type.valueId ?? -1, highestId(type.value));
    case 'struct': return Math.max(-1, ...type.fields.map(({ id, type: inner }) => Math.max(id ?? -1, highestId(inner))));
    default: return -1;
  }
}

function parseEvolved(json: unknown): EvolvedSchema {
  const struct = parseType(json);
  if (!isRecord(json) || typeof struct === 'string' || struct.type !== 'struct') {throw corrupt('Invalid schema');}
  return {
    ...struct, version: String(json.version_id ?? '0'),
    maxId: typeof json.max_column_id === 'number' ? json.max_column_id : highestId(struct),
  };
}

function parseJson(text: string): unknown {
  // Versions are instants, which are too long for a JavaScript number.
  try {return JSON.parse(text.replace(/(?<!\\)"version_id"\s*:\s*(\d+)/gu, '"version_id":"$1"')) as unknown;}
  catch (error) {throw corrupt('A schema is not valid JSON', error);}
}

/** @internal */
export function parseEvolvedSchema(text: string): EvolvedSchema {
  return parseEvolved(parseJson(text));
}

/** @internal Reads a `.schemacommit` file: every version of the schema, newest first. */
export function parseSchemaHistory(text: string): EvolvedSchema[] {
  const json = parseJson(text);
  if (!isRecord(json) || !Array.isArray(json.schemas)) {throw corrupt('A schema history file is invalid');}
  return json.schemas.map(parseEvolved);
}

function typeJson(type: HudiType): unknown {
  if (typeof type === 'string') {
    if (type === 'variant') {
      return { type: 'record', fields: Object.entries(variantIds).map(([name, id]) => ({
        id, name, optional: false, type: 'binary', doc: `Variant ${name} component`,
      })) };
    }
    return primitiveNames[type] ?? type;
  }
  switch (type.type) {
    case 'decimal': return type.size === undefined ? `decimal_bytes(${type.precision}, ${type.scale})`
      : `decimal_fixed(${type.precision}, ${type.scale})[${type.size}]`;
    case 'fixed': return `fixed[${type.size}]`;
    case 'vector': return `vector[${type.dimension}, ${type.element.toUpperCase()}, FIXED_BYTES]`;
    case 'enum': return 'string';
    case 'array': return { type: 'array', element_id: type.elementId, element: typeJson(type.element), element_optional: type.elementNullable };
    case 'map': return {
      type: 'map', key_id: type.keyId, key: 'string', value_id: type.valueId, value: typeJson(type.value), value_optional: type.valueNullable,
    };
    case 'struct': return { type: 'record', fields: type.fields.map(({ id, name, nullable, type: inner, doc }) => ({
      id, name, optional: nullable, type: typeJson(inner), ...(doc !== undefined && { doc }),
    })) };
  }
}

/** @internal */
export function printEvolvedSchema(schema: EvolvedSchema): string {
  const { type, fields } = typeJson({ type: 'struct', fields: schema.fields }) as { type: string; fields: unknown };
  return `{"max_column_id":${schema.maxId},"version_id":${schema.version},${JSON.stringify({ type, fields }).slice(1)}`;
}

/** @internal Puts a new version in front of the earlier ones. */
export function printSchemaHistory(schemas: readonly EvolvedSchema[]): string {
  return `{"schemas":[${schemas.map(printEvolvedSchema).join(',')}]}`;
}

interface IdSequence {next: number}

/** Numbers the columns of a struct first and what is inside them after, as Hudi does. */
function numberType(type: HudiType, ids: IdSequence): HudiType {
  if (typeof type === 'string') {return type;}
  switch (type.type) {
    case 'array': {
      const elementId = ids.next++;
      return { ...type, element: numberType(type.element, ids), elementId };
    }
    case 'map': {
      const keyId = ids.next++;
      const valueId = ids.next++;
      return { ...type, value: numberType(type.value, ids), keyId, valueId };
    }
    case 'struct': {
      const first = ids.next;
      ids.next += type.fields.length;
      return { ...type, fields: type.fields.map((field, index) => ({ ...field, id: first + index, type: numberType(field.type, ids) })) };
    }
    default: return type;
  }
}

/** @internal Gives ids to the columns of a schema that has none. */
export function numberSchema(schema: HudiStruct, version = '0'): EvolvedSchema {
  const ids = { next: 0 };
  const struct = numberType(withMetaFields(schema), ids) as HudiStruct;
  return { ...struct, version, maxId: ids.next - 1 };
}

/** The wanted type with the names its columns have in the file. */
function alignType(wanted: HudiType, current: HudiType, file: HudiType): HudiType {
  if (typeof wanted === 'string' || typeof current === 'string' || typeof file === 'string') {return wanted;}
  if (wanted.type === 'array' && current.type === 'array' && file.type === 'array') {
    const element = alignType(wanted.element, current.element, file.element);
    return element === wanted.element ? wanted : { ...wanted, element };
  }
  if (wanted.type === 'map' && current.type === 'map' && file.type === 'map') {
    const value = alignType(wanted.value, current.value, file.value);
    return value === wanted.value ? wanted : { ...wanted, value };
  }
  if (wanted.type !== 'struct' || current.type !== 'struct' || file.type !== 'struct') {return wanted;}
  const fields = wanted.fields.map((field) => alignField(field, current, file));
  return fields.every((field, index) => field === wanted.fields[index]) ? wanted : { ...wanted, fields };
}

function alignField(field: HudiField, current: HudiStruct, file: HudiStruct): HudiField {
  const known = fieldOf(current, field.name);
  if (known?.id === undefined) {return field;}
  const source = file.fields.find(({ id }) => id === known.id);
  // A column of the same name with another id was dropped before this one was added.
  if (!source) {return fieldOf(file, field.name) ? { ...field, stored: null } : field;}
  const type = alignType(field.type, known.type, source.type);
  if (type === field.type && source.name === field.name) {return field;}
  return { ...field, type, ...(source.name !== field.name && { stored: source.name }) };
}

/** @internal The versions of a table's schema, for tables whose columns were renamed, dropped or changed. */
export class SchemaVersions {
  private readonly versions = new Map<string, Promise<EvolvedSchema | undefined>>();
  private stored: Promise<readonly EvolvedSchema[]> | undefined;

  private constructor(private readonly timeline: Timeline, readonly current: EvolvedSchema, private readonly signal?: AbortSignal) {}

  /** Undefined for a table that goes by column names alone. */
  static async load(timeline: Timeline, until: string | undefined, signal?: AbortSignal): Promise<SchemaVersions | undefined> {
    for (const commit of timeline.commits.filter(({ time }) => until === undefined || time <= until).reverse()) {
      const { extra } = await commitMetadata(timeline, commit, signal);
      const text = extra.get(EVOLVED_SCHEMA_KEY);
      if (text) {return new SchemaVersions(timeline, parseEvolvedSchema(text), signal);}
      // Commits before the first change have a schema without ids, and so do all before them.
      if (extra.get('schema')) {return undefined;}
    }
    return undefined;
  }

  /** All versions kept by the table, newest first. */
  history(): Promise<readonly EvolvedSchema[]> {
    this.stored ??= this.readHistory();
    return this.stored;
  }

  private async readHistory(): Promise<readonly EvolvedSchema[]> {
    const { timeline, signal } = this;
    const { storage } = timeline;
    const completed = new Set(timeline.commits.map(({ time }) => time));
    const latest = (await storage.list(SCHEMA_FOLDER, signal)).map(({ name }) => name)
      .filter((name) => name.endsWith('.schemacommit') && completed.has(name.split(/[._]/u)[0] as string)).sort().at(-1);
    return latest === undefined ? [] : parseSchemaHistory(decodeUtf8(await storage.read(`${SCHEMA_FOLDER}/${latest}`, undefined, signal)));
  }

  /** The schema that a commit wrote its files with. */
  private at(instant: string): Promise<EvolvedSchema | undefined> {
    let version = this.versions.get(instant);
    if (!version) {
      version = this.find(instant);
      this.versions.set(instant, version);
    }
    return version;
  }

  private async find(instant: string): Promise<EvolvedSchema | undefined> {
    const { timeline, signal } = this;
    const commit = timeline.commits.find(({ time }) => time === instant);
    const extra = commit && (await commitMetadata(timeline, commit, signal)).extra;
    const own = extra?.get(EVOLVED_SCHEMA_KEY);
    if (own) {return parseEvolvedSchema(own);}
    const time = /^\d+$/u.test(instant) ? BigInt(instant) : 0n;
    const [version] = (await this.history()).filter((candidate) => BigInt(candidate.version) <= time)
      .sort((left, right) => BigInt(left.version) < BigInt(right.version) ? 1 : -1);
    if (version) {return version;}
    const plain = extra?.get('schema');
    return plain ? numberSchema(cachedSchema(plain)) : undefined;
  }

  /** The columns with the names they have in a file that `instant` wrote. */
  async align(columns: readonly HudiField[], stored: HudiStruct, instant: string): Promise<readonly HudiField[]> {
    const version = await this.at(instant);
    if (!version) {return columns;}
    return columns.map((field) => {
      const aligned = alignField(field, this.current, version);
      // A file that already has the new name was written after the change.
      if (typeof aligned.stored === 'string' && !storedField(stored, aligned) && fieldOf(stored, field.name)) {return field;}
      return aligned;
    });
  }
}

const integral = new Set(['int', 'long']);
const fractional = new Set(['float', 'double']);

/** @internal Whether stored values of one type can be read as another. */
export function canChangeType(from: HudiType, to: HudiType): boolean {
  const source = typeof from === 'string' ? from : from.type;
  const target = typeof to === 'string' ? to : to.type;
  if (typeof from !== 'string' && typeof to !== 'string' && from.type === 'decimal' && to.type === 'decimal') {
    if (from.size !== undefined && to.size !== undefined && from.size > to.size) {return false;}
    return to.precision - to.scale >= from.precision - from.scale && to.scale >= from.scale;
  }
  switch (source) {
    case 'int': return target === 'long' || fractional.has(target) || target === 'string' || target === 'decimal';
    case 'long': return fractional.has(target) || target === 'string' || target === 'decimal';
    case 'float': return target === 'double' || target === 'string' || target === 'decimal';
    case 'double': return target === 'string' || target === 'decimal';
    case 'date': case 'binary': case 'decimal': return target === 'string';
    case 'string': return target === 'date' || target === 'decimal' || target === 'binary';
    default: return integral.has(source) && source === target;
  }
}

/** Where a column goes among its siblings. */
export type ColumnPosition = 'first' | { readonly before: string } | { readonly after: string };

/** A change to the columns of a table. Dots lead into structs, `element` and `value` into arrays and maps. */
export type SchemaChange =
  | { readonly op: 'add'; readonly column: string; readonly type: HudiType; readonly doc?: string; readonly position?: ColumnPosition }
  | { readonly op: 'drop'; readonly column: string }
  | { readonly op: 'rename'; readonly column: string; readonly name: string }
  | { readonly op: 'type'; readonly column: string; readonly type: HudiType }
  | { readonly op: 'nullable'; readonly column: string }
  | { readonly op: 'doc'; readonly column: string; readonly doc: string }
  | { readonly op: 'move'; readonly column: string; readonly position: ColumnPosition };

type EditFields = (fields: readonly HudiField[]) => readonly HudiField[];

/** Applies an edit to the struct that a path leads to. */
function editStruct(type: HudiType, path: readonly string[], whole: string, edit: EditFields): HudiType {
  const [head, ...rest] = path;
  if (typeof type !== 'string') {
    if (type.type === 'struct') {
      if (head === undefined) {return { ...type, fields: edit(type.fields) };}
      const target = fieldOf(type, head);
      if (target) {
        return { ...type, fields: type.fields.map((field) => field === target ? { ...field, type: editStruct(field.type, rest, whole, edit) } : field) };
      }
    }
    if (type.type === 'array' && head === 'element') {return { ...type, element: editStruct(type.element, rest, whole, edit) };}
    if (type.type === 'map' && head === 'value') {return { ...type, value: editStruct(type.value, rest, whole, edit) };}
  }
  throw invalid(`The table has no struct column ${JSON.stringify(whole)}`);
}

function moveField(fields: readonly HudiField[], field: HudiField, position: ColumnPosition | undefined): readonly HudiField[] {
  const others = fields.filter((other) => other !== field);
  if (position === undefined) {return [...others, field];}
  const name = position === 'first' ? undefined : 'before' in position ? position.before : position.after;
  const own = others.findIndex((other) => name === undefined ? !isMetaField(other.name) : other.name === name);
  if (own < 0 && name !== undefined) {throw invalid(`There is no column ${JSON.stringify(name)} to put ${JSON.stringify(field.name)} next to`);}
  if (name !== undefined && isMetaField(name)) {throw invalid('Columns go after the ones that Hudi adds');}
  const index = (own < 0 ? others.length : own) + (typeof position === 'object' && 'after' in position ? 1 : 0);
  return [...others.slice(0, index), field, ...others.slice(index)];
}

/** @internal The schema after a change. */
export function changeSchema(schema: EvolvedSchema, change: SchemaChange, version: string): EvolvedSchema {
  const { column } = change;
  const path = column.split('.');
  const name = path.pop() ?? '';
  if (name === '' || path.length === 0 && isMetaField(name)) {throw invalid(`Column ${JSON.stringify(column)} cannot be changed`);}
  const ids = { next: schema.maxId + 1 };
  const taken = (fields: readonly HudiField[], wanted: string): void => {
    if (fields.some((field) => field.name.toLowerCase() === wanted.toLowerCase())) {throw invalid(`The table already has a column ${JSON.stringify(wanted)}`);}
  };
  // Elements and values are not fields of their own, so type changes reach them through their parent.
  if (change.op === 'type' && path.length > 0 && (name === 'element' || name === 'value')) {
    const changed = editNested(schema, path, column, change.type);
    if (changed) {return { ...schema, ...changed, version };}
  }
  const edit: EditFields = (fields) => {
    if (change.op === 'add') {
      taken(fields, name);
      const id = ids.next++;
      const added: HudiField = {
        name, type: numberType(change.type, ids), nullable: true, id, ...(change.doc !== undefined && { doc: change.doc }),
      };
      return moveField(fields, added, change.position);
    }
    const field = fields.find((candidate) => candidate.name === name);
    if (!field) {throw invalid(`The table has no column ${JSON.stringify(column)}`);}
    const replace = (values: Partial<HudiField>): readonly HudiField[] => fields.map((other) => other === field ? { ...field, ...values } : other);
    switch (change.op) {
      case 'drop':
        if (fields.length === 1) {throw invalid(`${JSON.stringify(column)} is the last column of its struct`);}
        return fields.filter((other) => other !== field);
      case 'rename':
        if (change.name === '' || change.name.includes('.')) {throw invalid(`Not a column name: ${JSON.stringify(change.name)}`);}
        taken(fields.filter((other) => other !== field), change.name);
        return replace({ name: change.name });
      case 'type':
        checkTypeChange(column, field.type, change.type);
        return replace({ type: change.type });
      case 'nullable': return replace({ nullable: true });
      case 'doc': return replace({ doc: change.doc });
      case 'move': return moveField(fields, field, change.position);
    }
  };
  const struct = editStruct({ type: 'struct', fields: schema.fields }, path, path.join('.'), edit) as HudiStruct;
  return { ...schema, fields: struct.fields, version, maxId: ids.next - 1 };
}

function checkTypeChange(column: string, from: HudiType, to: HudiType): void {
  if (!canChangeType(from, to)) {
    throw invalid(`Column ${JSON.stringify(column)} cannot change from ${typeof from === 'string' ? from : from.type} to ${typeof to === 'string' ? to : to.type}`);
  }
}

/** Changes the element type of an array or the value type of a map. Undefined when the path leads to a struct. */
function editNested(schema: EvolvedSchema, path: readonly string[], column: string, type: HudiType): HudiStruct | undefined {
  const visit = (current: HudiType, rest: readonly string[]): HudiType | undefined => {
    if (typeof current === 'string') {return undefined;}
    const [head, ...next] = rest;
    if (head === undefined) {
      if (current.type === 'array') {checkTypeChange(column, current.element, type); return { ...current, element: type };}
      if (current.type === 'map') {checkTypeChange(column, current.value, type); return { ...current, value: type };}
      return undefined;
    }
    if (current.type === 'struct') {
      const target = fieldOf(current, head);
      const changed = target && visit(target.type, next);
      return changed && { ...current, fields: current.fields.map((field) => field === target ? { ...field, type: changed } : field) };
    }
    if (current.type === 'array' && head === 'element') {const element = visit(current.element, next); return element && { ...current, element };}
    if (current.type === 'map' && head === 'value') {const value = visit(current.value, next); return value && { ...current, value };}
    return undefined;
  };
  return visit({ type: 'struct', fields: schema.fields }, path) as HudiStruct | undefined;
}
