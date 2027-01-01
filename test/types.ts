// Checked by the compiler alone: what rows look like, and what is refused.
import { createTable, inferSchema, openTable, s } from 'hudi-typescript';
import type { BuilderRow, Builders, BuilderWriteRow, HudiTable, RowMerge } from 'hudi-typescript';
import type { RecordBatch, Schema } from 'arrow-typescript';
import { arrowSchema, scanArrow } from 'hudi-typescript/arrow';

type Same<Left, Right> = [Left, Right] extends [Right, Left] ? { [Key in keyof Left | keyof Right]: 1 } extends { [Key in keyof Left & keyof Right]: 1 } ? true : false : false;
function is<Expected>() {return <Value>(_value: Value, _same: Same<Value, Expected>): void => {};}

const fields = { id: s.long(), note: s.string().nullable() } satisfies Builders;
declare const read: BuilderRow<typeof fields>;
is<{ id: bigint; note: string | null }>()(read, true);
const input: BuilderWriteRow<typeof fields> = { id: 1 };
void input;
// @ts-expect-error Writes require the key even when nullable fields are omitted.
const invalid: BuilderWriteRow<typeof fields> = {};
void invalid;

const schema = s.struct({
  id: s.string(), n: s.long(), fare: s.decimal(10, 2).nullable(), tags: s.array(s.string()), at: s.timestamp(), place: s.struct({ zip: s.string().nullable() }), points: s.vector(3, 'double'),
});

export async function rows(): Promise<void> {
  const table = await createTable('./t', schema, { recordKey: 'id', orderingFields: ['at'], 'hoodie.parquet.small.file.limit': 0 });
  const page = await table.changePage({ columns: ['id', 'n'], maxCommits: 2 });
  for await (const change of page.changes) {
    if (change.after) {is<{ id: string; n: bigint }>()(change.after, true);}
  }
  await table.changePage({ after: page.cursor });
  // @ts-expect-error: projected fields must exist
  await table.changePage({ columns: ['absent'] });
  const [row] = await table.read();
  is<{ id: string; n: bigint; fare: string | null; tags: string[]; at: bigint; place: { zip: string | null }; points: Float64Array }>()(row!, true);
  const [some] = await table.read({ columns: ['id', 'n', '_hoodie_commit_time'], where: ({ n }) => n > 1n });
  is<{ id: string; n: bigint; _hoodie_commit_time: string }>()(some!, true);
  const { columns } = await table.readColumnar({ columns: ['n'] });
  is<ArrayLike<bigint>>()(columns.n, true);
  is<Schema>()(arrowSchema(table, { columns: ['n', '_hoodie_commit_time'] }), true);
  for await (const batch of scanArrow(table, { columns: ['fare'], where: ({ n }) => n > 1n })) {
    is<RecordBatch>()(batch, true);
  }
  // @ts-expect-error: the projection belongs to the table schema
  scanArrow(table, { columns: ['other'] });
  // @ts-expect-error: the schema and the scan accept the same columns
  arrowSchema(table, { columns: ['other'] });

  // Nullable columns can be left out, and columns take what converts without a loss.
  await table.append([{ id: 'a', n: 1, tags: [], at: new Date(), place: {}, points: [1, 2, 3] }]);
  await table.update({ values: ({ n }) => ({ n: n + 1n, fare: 2.5 }), where: { op: 'in', column: 'place.zip', values: ['1'] } });
  await table.upsert([], { deleteWhen: ({ fare }) => fare === null });
  // @ts-expect-error: a required column is missing
  await table.append([{ id: 'a' }]);
  // @ts-expect-error: no such column
  await table.read({ columns: ['other'] });
  // @ts-expect-error: no such column
  await table.read({ where: { op: 'eq', column: 'other', value: 1 } });
  // @ts-expect-error: delete goes by a filter or by keys
  await table.delete({ where: 'n = 1', keys: ['a'] });
  // @ts-expect-error: settings hold texts, numbers and booleans
  await table.append([], { 'hoodie.any': {} });
  // @ts-expect-error: no such option
  await table.append([], { other: 1 });
}

export async function columnChanges(): Promise<void> {
  const table = await openTable('./t', { schema: s.struct({ id: s.string(), n: s.integer() }) });
  const more = await table.addColumns({ tip: s.double().nullable() });
  const renamed = await (await more.renameColumn('tip', 'extra')).changeColumn('n', { type: s.long(), nullable: true });
  is<{ id: string; n: bigint | null; extra: number | null }>()((await renamed.read())[0]!, true);
  const fewer = await renamed.dropColumn('extra');
  is<{ id: string; n: bigint | null }>()((await fewer.read())[0]!, true);
  // @ts-expect-error: new columns are nullable
  await table.addColumns({ tip: s.double() });
}

export async function anyTable(): Promise<HudiTable> {
  const table = await openTable('./t');
  is<Record<string, unknown>>()((await table.read())[0]!, true);
  for await (const change of table.changes()) {
    if (change.op === 'insert') {is<null>()(change.before, true);} else {is<Record<string, unknown>>()(change.before, true);}
  }
  return table;
}

const merge: RowMerge<{ id: string; n: bigint }> = (older, newer) => older && newer ? { id: newer.id, n: older.n + newer.n } : newer;

export async function others(): Promise<void> {
  await createTable('./m', s.struct({ id: s.string(), n: s.long() }), { recordKey: 'id', merge });
  const inferred = await createTable('./i', inferSchema([{ a: 1, b: 'x' }, { a: 2, b: null }]));
  is<{ a: number | bigint; b: string | null }>()((await inferred.read())[0]!, true);
}
