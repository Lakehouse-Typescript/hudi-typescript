import { HudiError, invalid } from './errors.js';
import { keyGenerator, recordKeys } from './key-generator.js';
import { columnPath } from './ordering.js';
import type { Condition } from './predicate.js';
import { rowReader } from './row-values.js';
import type { Row } from './schema-builder.js';
import { fieldOf, kindOf, RECORD_KEY_FIELD } from './schema.js';
import type { HudiField, HudiStruct } from './schema.js';
import type { Settings } from './settings.js';
import type { TableConfig } from './table-config.js';
import { isRecord } from './text.js';

/**
 * The key of a row: the value of the key column, or an object with all key columns. An object that has the partition columns
 * too, such as a whole row, is looked for in its partition only.
 */
export type RowKey = string | number | bigint | Date | Uint8Array | object;

/** @internal */
export function needsKey({ recordKeyFields }: TableConfig, what: string): void {
  if (recordKeyFields.length === 0) {throw new HudiError('INVALID_OPERATION', `${what} needs a table with a recordKey`);}
}

/** @internal Keys that were given as values or objects, in the table's own form. */
export function readKeys(config: TableConfig, settings: Settings, schema: HudiStruct, keys: Iterable<RowKey>): { keys: string[]; partitions: string[] | undefined } {
  const top = (names: readonly string[]): string[] => [...new Set(names.map((name) => fieldOf(schema, name) ? name : name.split('.')[0] as string))];
  const keyNames = top(config.recordKeyFields);
  const partitionNames = top(config.partitionSpec.map(({ name }) => name));
  const [only] = keyNames;
  const isPlain = (key: unknown): key is Row => isRecord(key) && !(key instanceof Date) && !(key instanceof Uint8Array);
  const list = Array.from(keys, (key): Row => {
    if (isPlain(key)) {return key;}
    if (keyNames.length !== 1 || only === undefined || config.recordKeyFields[0] !== only) {throw invalid(`A key of this table is an object with ${config.recordKeyFields.join(', ')}`);}
    return { [only]: key };
  });
  const hasPartitions = partitionNames.length > 0 && list.every((key) => partitionNames.every((name) => name in key));
  const names = [...new Set([...keyNames, ...hasPartitions || partitionNames.length === 0 ? partitionNames : []])];
  const fields = names.flatMap((name) => fieldOf(schema, name) ?? []);
  const read = rowReader(fields);
  const columns: unknown[][] = schema.fields.map(() => []);
  const slots = fields.map((field) => schema.fields.indexOf(field));
  for (const [row, key] of list.entries()) {
    const values = read(Object.fromEntries(names.map((name) => [name, key[name]])));
    for (const [index, slot] of slots.entries()) {(columns[slot] as unknown[])[row] = values[index];}
  }
  const key = recordKeys(config, schema.fields, settings.get);
  if (!key) {throw new HudiError('INVALID_OPERATION', 'Keys need a table with a recordKey');}
  const generator = hasPartitions || partitionNames.length === 0 ? keyGenerator(config, schema.fields, settings.get) : undefined;
  return { keys: list.map((_, row) => key(columns, row)), partitions: generator && list.map((_, row) => generator.partition(columns, row)) };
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
