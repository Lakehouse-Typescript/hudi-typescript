import type { ColumnsChange, MovedColumn } from './draft.js';
import { HudiError, invalid } from './errors.js';
import type { IndexDefinitions } from './index-definitions.js';
import { indexedColumn } from './index-definitions.js';
import { MetadataPartition } from './metadata-table.js';
import type { SchemaNode } from './schema-builder.js';
import { changeSchema, numberSchema, plainHistory, schemaHistory, sparingIds, withVersion } from './schema-evolution.js';
import type { ColumnPosition, EvolvedSchema, SchemaChange } from './schema-evolution.js';
import { isMetaField, sameType, withoutMetaFields } from './schema.js';
import { serviceContext } from './service.js';
import type { HudiSettings } from './settings.js';
import type { TableConfig } from './table-config.js';
import { transact } from './transaction.js';
import type { Transaction } from './transaction.js';
import type { WriteContext } from './write-context.js';

/** Options of all changes to columns. Any setting of Hudi goes in by its own name and holds for this change only. */
export interface ColumnOptions extends HudiSettings {
  readonly signal?: AbortSignal;
}

export interface AddColumnsOptions extends ColumnOptions {
  /** Where the columns go: `first`, or next to another one. They go last by default. */
  readonly position?: ColumnPosition;
}

/** New columns by name. Dots lead into structs, `element` and `value` into arrays and maps. */
export type NewColumns = Readonly<Record<string, SchemaNode<unknown, true>>>;

/** What to change about a column. */
export interface ColumnChange<Value = unknown, Input = Value, Nullable extends boolean = boolean> extends ColumnOptions {
  /** A wider type, such as `s.long()` for a column of `int`. Files keep the values that they have, which are converted when they are read. */
  readonly type?: SchemaNode<Value, boolean, Input>;
  /** `true` lets the column hold null. */
  readonly nullable?: Nullable;
  readonly doc?: string;
  /** Moves the column: `first`, or next to another one. */
  readonly position?: ColumnPosition;
}

/** @internal */
export function addedColumns(columns: NewColumns, position: ColumnPosition | undefined): SchemaChange[] {
  const last = new Map<string, string>();
  return Object.entries(columns).map(([column, { hudiType, isNullable, comment }]) => {
    if (!(isNullable as boolean)) {throw invalid(`Column ${JSON.stringify(column)} has to be nullable, as it is null in the rows that are there`);}
    const end = column.lastIndexOf('.');
    const [parent, name] = [column.slice(0, Math.max(end, 0)), column.slice(end + 1)];
    // Several columns stay in the order in which they are given.
    const before = last.get(parent);
    const place = position !== undefined && before !== undefined ? { after: before } : position;
    last.set(parent, name);
    return { op: 'add', column, type: hudiType, ...(comment !== undefined && { doc: comment }), ...(place !== undefined && { position: place }) };
  });
}

/** @internal */
export function changedColumn(column: string, { type, nullable, doc, position }: ColumnChange<unknown, unknown>): SchemaChange[] {
  if (nullable === false) {throw invalid(`Column ${JSON.stringify(column)} may have nulls already, so it stays nullable`);}
  return [
    ...type ? [{ op: 'type', column, type: type.hudiType } as const] : [], ...nullable || type?.isNullable ? [{ op: 'nullable', column } as const] : [],
    ...doc !== undefined ? [{ op: 'doc', column, doc } as const] : [], ...position !== undefined ? [{ op: 'move', column, position } as const] : [],
  ];
}

const isWithin = (path: string, parent: string): boolean => path === parent || path.startsWith(`${parent}.`);

/** Columns that the layout of the table or its indexes rest on keep their name and type. */
function checkChange(change: SchemaChange, config: TableConfig, definitions: IndexDefinitions): void {
  if (change.op !== 'drop' && change.op !== 'rename' && change.op !== 'type') {return;}
  const { column } = change;
  const verb = change.op === 'type' ? 'get another type' : change.op === 'drop' ? 'be dropped' : 'be renamed';
  const roles: [readonly string[], string][] = [
    [config.recordKeyFields, 'is a part of the record key'], [config.partitionFields, 'tells the partition of a row'],
    [config.orderingFields, 'decides which of two rows is newer'], [[config.get('hoodie.payload.delete.field') ?? ''], 'marks deleted rows'],
  ];
  for (const [names, role] of roles) {
    if (names.some((name) => isWithin(name, column))) {throw new HudiError('INVALID_OPERATION', `Column ${JSON.stringify(column)} ${role}, so it cannot ${verb}`);}
  }
  for (const name of config.metadataPartitions) {
    if (!name.startsWith(MetadataPartition.secondaryIndex) && !name.startsWith(MetadataPartition.expressionIndex)) {continue;}
    if (isWithin(indexedColumn(definitions.require(name)), column)) {
      throw new HudiError('INVALID_OPERATION', `Column ${JSON.stringify(column)} cannot ${verb} while the index ${name} is on it. Drop the index first`);
    }
  }
}

async function planChange({ snapshot, config, definitions, settings, instant, signal }: Transaction, changes: readonly SchemaChange[]): Promise<ColumnsChange | undefined> {
  const { schema, versions, timeline } = snapshot;
  const history = versions ? await schemaHistory(timeline, signal) : await plainHistory(timeline, schema, signal);
  const plain = numberSchema(schema, config.metaFields);
  let [next, current] = [plain, sparingIds(versions?.current ?? history[0] as EvolvedSchema, history)];
  let needsIds = versions !== undefined || settings.flag('hoodie.schema.on.read.enable', false);
  for (const change of changes) {
    checkChange(change, config, definitions);
    const before = next;
    next = changeSchema(next, change, instant);
    current = changeSchema(current, change, instant);
    // Files keep the names and types that they were written with. Only the versions of the schema tell which those are.
    needsIds ||= idChanges.has(change.op) && !isSame(before, next);
  }
  if (isSame(plain, next)) {return undefined;}
  const former = new Set(history.flatMap(({ fields }) => fields.map(({ name }) => name)));
  const moved = next.fields.filter(({ name }) => !isMetaField(name)).flatMap((field): MovedColumn[] => {
    const source = plain.fields.find(({ id }) => id === field.id);
    if (!source) {return former.has(field.name) ? [{ field, source }] : [];}
    return source.name === field.name && sameType(source.type, field.type) ? [] : [{ field, source }];
  });
  return { schema: withoutMetaFields(next), moved, ...(needsIds && { versions: { current, before: withVersion(history, versions?.current) } }) };
}

const idChanges: ReadonlySet<SchemaChange['op']> = new Set(['drop', 'rename', 'type']);
const isSame = (left: EvolvedSchema, right: EvolvedSchema): boolean => JSON.stringify(left.fields) === JSON.stringify(right.fields);

/** @internal Changes the columns of a table in one commit. */
export async function changeColumns(context: WriteContext, changes: readonly SchemaChange[], options: ColumnOptions = {}): Promise<void> {
  if (changes.length === 0) {return;}
  await transact(
    serviceContext(context, options), ({ type }) => ({ action: type === 'copy-on-write' ? 'commit' : 'deltacommit', operation: 'ALTER_SCHEMA' }),
    async (transaction) => {
      const columns = await planChange(transaction, changes);
      return columns && { files: [], columns };
    },
  );
}
