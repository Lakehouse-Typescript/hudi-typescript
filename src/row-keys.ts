import { HudiError, invalid } from './errors.js';
import { keyGenerator, partitionKey, recordKeys } from './key-generator.js';
import { columnPath } from './ordering.js';
import type { Condition } from './predicate.js';
import { captureLiteral } from './read-options.js';
import { valueWriter } from './row-values.js';
import type { Row } from './schema-builder.js';
import { fieldOf, kindOf, RECORD_KEY_FIELD } from './schema.js';
import type { HudiField, HudiStruct, HudiType } from './schema.js';
import type { Settings } from './settings.js';
import type { TableConfig } from './table-config.js';
import type { IndexChoice, Wanted } from './tagging.js';
import { isRecord } from './text.js';

/**
 * The key of a row: the value of the key column, or an object with all key columns. An object that has the partition columns
 * too, such as a whole row, is looked for in its partition only when keys are unique per partition.
 */
export type RowKey = string | number | bigint | Date | Uint8Array | object;

/** @internal */
export function needsKey({ recordKeyFields }: TableConfig, what: string): void {
  if (recordKeyFields.length === 0) {throw new HudiError('INVALID_OPERATION', `${what} needs a table with a recordKey`);}
}

interface RequestedKeys extends Wanted {
  /** First request for this row, whether by key alone or by key and partition. */
  position(key: string, partition: string): number | undefined;
}

function keyColumns(config: TableConfig, schema: HudiStruct) {
  const top = (names: readonly string[]): string[] => [...new Set(names.map((name) => fieldOf(schema, name) ? name : name.split('.')[0] as string))];
  return { keyNames: top(config.recordKeyFields), partitionNames: top(config.partitionSpec.map(({ name }) => name)) };
}

// A dotted key can refer to a date or a byte view inside a struct.
function captureField(type: HudiType, value: unknown): unknown {
  if (typeof type === 'string' || type.type !== 'struct' || !isRecord(value)) {return captureLiteral(value);}
  const copy: Row = Object.create(null);
  for (const key of Object.keys(value)) {
    if (!fieldOf(type, key)) {copy[key] = value[key];}
  }
  for (const field of type.fields) {
    if (Object.hasOwn(value, field.name)) {copy[field.name] = captureField(field.type, value[field.name]);}
  }
  return copy;
}

/** @internal Keep just the key and partition fields before an iterator can reuse the row. */
export function captureKeys(config: TableConfig, schema: HudiStruct, keys: Iterable<RowKey>): RowKey[] {
  const { keyNames, partitionNames } = keyColumns(config, schema);
  const names = new Set([...keyNames, ...partitionNames]);
  const fields = schema.fields.filter(({ name }) => names.has(name));
  return Array.from(keys, (key) => {
    if (!isRecord(key) || key instanceof Date) {return captureLiteral(key) as RowKey;}
    const row: Row = Object.create(null);
    for (const { name, type } of fields) {
      if (name in key) {row[name] = captureField(type, key[name]);}
    }
    return row;
  });
}

/** @internal Keys to look up and the partitions in which they match. */
export function readKeys(
  config: TableConfig, settings: Settings, schema: HudiStruct, keys: Iterable<RowKey>, scope: IndexChoice['scope'],
): RequestedKeys {
  const { keyNames, partitionNames } = keyColumns(config, schema);
  const [only] = keyNames;
  const isPlain = (key: unknown): key is Row => isRecord(key) && !(key instanceof Date) && !(key instanceof Uint8Array);
  const list = Array.from(keys, (key): Row => {
    if (isPlain(key)) {return key;}
    if (keyNames.length !== 1 || only === undefined || config.recordKeyFields[0] !== only) {throw invalid(`A key of this table is an object with ${config.recordKeyFields.join(', ')}`);}
    return { [only]: key };
  });
  const given = list.map((key) => partitionNames.every((name) => name in key));
  // Table-wide indexes ignore partition hints but still validate fully specified batches.
  const withPartitions = scope === 'partition' ? given.some(Boolean) : given.every(Boolean);
  const names = new Set([...keyNames, ...withPartitions ? partitionNames : []]);
  const columns: unknown[][] = schema.fields.map(() => []);
  for (const [slot, field] of schema.fields.entries()) {
    if (!names.has(field.name)) {continue;}
    const take = valueWriter(field);
    const required = keyNames.includes(field.name);
    columns[slot] = list.map((key, row) => required || given[row] ? take(key[field.name]) : undefined);
  }
  const key = recordKeys(config, schema.fields, settings.get, 'input');
  if (!key) {throw new HudiError('INVALID_OPERATION', 'Keys need a table with a recordKey');}
  const generator = withPartitions ? keyGenerator(config, schema.fields, settings.get) : undefined;
  const records = list.map((_, row) => key(columns, row));
  const partitions = given.map((present, row) => present ? generator?.partition(columns, row) : undefined);
  return requestedKeys(records, scope === 'partition' ? partitions : undefined);
}

function requestedKeys(keys: string[], partitions: (string | undefined)[] | undefined): RequestedKeys {
  const anywhere = new Map<string, number>();
  const local = new Map<string, number>();
  for (const [row, record] of keys.entries()) {
    const partition = partitions?.[row];
    if (partition !== undefined) {
      const place = partitionKey(partition, record);
      if (!local.has(place)) {local.set(place, row);}
    } else if (!anywhere.has(record)) {anywhere.set(record, row);}
  }
  const position = (record: string, partition: string): number | undefined => {
    const any = anywhere.get(record);
    const here = local.size ? local.get(partitionKey(partition, record)) : undefined;
    return here === undefined ? any : any === undefined ? here : Math.min(here, any);
  };
  if (partitions?.every((partition) => partition !== undefined)) {
    return { keys, partitions, rows: [...local.values()], position };
  }
  // A mixed batch must look in every partition. Look up each key once and check its scope on the resulting slices.
  const requests = local.size ? new Map(anywhere) : anywhere;
  for (const row of local.values()) {requests.set(keys[row] as string, row);}
  return { keys, partitions: undefined, rows: [...requests.values()], position };
}

/** Types of key columns whose equal values have one text in keys, whatever the writer's settings were. */
const plainKeys = new Set(['string', 'uuid', 'enum', 'int', 'long']);
const maxKeys = 1000;

/** @internal The only record keys that rows can have for which a condition holds. Undefined if it leaves that open, or allows too many. */
export function wantedKeys(condition: Condition, config: TableConfig, columns: readonly HudiField[], settings: Settings): string[] | undefined {
  const given = condition.listed(RECORD_KEY_FIELD);
  if (given) {return given.length <= maxKeys ? given as string[] : undefined;}
  const { recordKeyFields: names, keyGenerator: kind } = config;
  if (names.length === 0 || kind === 'user-provided') {return undefined;}
  let rows: unknown[][] = [[]];
  const fields: HudiField[] = [];
  for (const name of names) {
    const type = columnPath(columns, name)?.type;
    const values = condition.listed(name);
    if (!type || !plainKeys.has(kindOf(type)) || !values || rows.length * values.length > maxKeys) {return undefined;}
    fields.push({ name, type, nullable: true });
    rows = rows.flatMap((row) => values.map((value) => [...row, value]));
  }
  // No row has a key without any text.
  rows = rows.filter((row) => row.some((value) => value !== ''));
  const vectors = names.map((_, slot) => rows.map((row) => row[slot]));
  const key = recordKeys(config, fields, settings.get);
  const keys = rows.map((_, row) => key?.(vectors, row) as string);
  // Writers of tables with one key column and a complex key generator name the column in the key, or do not.
  return names.length === 1 && kind !== 'simple' ? [...new Set(rows.flatMap(([value], row) => [keys[row] as string, String(value), `${names[0]}:${String(value)}`]))] : keys;
}
