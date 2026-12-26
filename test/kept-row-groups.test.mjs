import assert from 'node:assert/strict';
import { test } from 'node:test';
import { MemoryStorage } from '../dist/memory-storage.js';
import { ParquetFile, bytesSource } from '../dist/parquet-read.js';
import { ParquetFileWriter } from '../dist/parquet-write.js';
import { s } from '../dist/schema-builder.js';
import { createTable, openTable } from '../dist/table.js';

const rows = 70_000;
const field = (name, type, nullable = true) => ({ name, type, nullable });
const schema = {
  type: 'struct', fields: [
    field('id', 'string', false), field('long', 'string'), field('n', 'long'), field('x', 'double'), field('file', 'string', false),
    field('tags', { type: 'array', element: 'string', elementNullable: true }), field('none', 'int'),
  ],
};
const options = { codec: 'zstd', pageBytes: 1 << 16, dictionary: true, distinct: new Set(['id']), groupRows: rows };
const columnsOf = (first, count, file) => [
  Array.from({ length: count }, (_, i) => `key-${String(first + i).padStart(8, '0')}`),
  Array.from({ length: count }, (_, i) => i % 7 === 0 ? null : `a text that begins the same way ${(first + i) * 7919 % 100_003}`),
  Array.from({ length: count }, (_, i) => i % 5 === 0 ? null : BigInt(first + i)),
  Array.from({ length: count }, (_, i) => i === 40 ? NaN : (first + i) / 8),
  Array(count).fill(file),
  Array.from({ length: count }, (_, i) => i % 3 === 0 ? null : ['a', null, `t${i % 11}`]),
  Array(count).fill(null),
];

test('row groups of another file keep their pages, and get the same summaries as if they were written anew', async () => {
  const [first, second, added] = [columnsOf(0, rows, 'old'), columnsOf(rows, rows, 'old'), columnsOf(2 * rows, 500, 'new')];
  const source = new ParquetFileWriter(schema, options);
  for (const columns of [first, second]) {source.append(columns, rows);}
  const file = await ParquetFile.open(bytesSource(source.finish([]).bytes));
  assert.equal(file.groups.length, 2);

  const [copied, anew] = [new ParquetFileWriter(schema, options), new ParquetFileWriter(schema, options)];
  assert.ok(copied.matches(file));
  for (const group of file.groups) {assert.ok(await copied.copy(file, group, new Map([['file', Array(rows).fill('new')]])));}
  for (const columns of [first, second]) {anew.append(columns.with(4, Array(rows).fill('new')), rows);}
  for (const writer of [copied, anew]) {writer.append(added, 500);}
  await copied.settle();
  const [left, right] = [copied.finish([]), anew.finish([])];
  assert.equal(left.rows, 2 * rows + 500);
  assert.deepEqual(left.columns, right.columns);

  const [own, other] = await Promise.all([left, right].map(({ bytes }) => ParquetFile.open(bytesSource(bytes))));
  for (const [index, group] of own.groups.entries()) {
    const [got, wanted] = await Promise.all([own.readGroup(group, schema.fields), other.readGroup(other.groups[index], schema.fields)]);
    assert.deepEqual(got.map((column) => Array.from(column)), wanted.map((column) => Array.from(column)));
  }
});

test('a file with other columns or another codec is written anew', async () => {
  const source = new ParquetFileWriter(schema, options);
  source.append(columnsOf(0, rows, 'old'), rows);
  const file = await ParquetFile.open(bytesSource(source.finish([]).bytes));
  const change = (name, type) => ({ ...schema, fields: schema.fields.map((own) => own.name === name ? field(name, type) : own) });
  assert.equal(new ParquetFileWriter(change('n', 'int'), options).matches(file), false);
  assert.equal(new ParquetFileWriter(change('id', 'string'), options).matches(file), false);
  assert.equal(await new ParquetFileWriter(schema, { ...options, codec: 'snappy' }).copy(file, file.groups[0], new Map()), false);
});

for (const metaFields of [true, false]) {
  test(`changes to a few rows of a big file ${metaFields ? 'with' : 'without'} meta columns`, async () => {
    const storage = new MemoryStorage();
    const wide = s.struct({ id: s.string(), city: s.string(), n: s.integer() });
    const row = (n, city = `city ${n % 40}`) => ({ id: `id-${String(n).padStart(7, '0')}`, city, n });
    const model = new Map(Array.from({ length: 2 * rows }, (_, n) => [row(n).id, row(n)]));
    const table = await createTable(storage, wide, { name: 'big', type: 'copy-on-write', recordKey: 'id', 'hoodie.populate.meta.fields': metaFields });
    await table.append([...model.values()]);
    const change = async (run, edit) => {
      await run(await openTable(storage));
      edit();
      const seen = await (await openTable(storage)).read();
      assert.equal(seen.length, model.size);
      for (const own of seen) {assert.deepEqual(own, model.get(own.id));}
    };
    await change((own) => own.upsert([row(5, 'new'), row(900_000)]), () => {for (const own of [row(5, 'new'), row(900_000)]) {model.set(own.id, own);}});
    await change((own) => own.delete({ keys: [row(2 * rows - 1).id] }), () => {model.delete(row(2 * rows - 1).id);});
    await change((own) => own.update({ where: "city = 'city 3' and n < 100", values: { n: -1 } }), () => {
      for (const own of model.values()) {if (own.city === 'city 3' && own.n < 100) {model.set(own.id, { ...own, n: -1 });}}
    });
    await change((own) => own.delete({ where: ({ n }) => n === 77 }), () => {model.delete(row(77).id);});
  });
}

test('an upsert keeps the pages of unchanged columns and refreshes the row metadata', async () => {
  const storage = new MemoryStorage();
  const fields = s.struct({ id: s.string(), city: s.string(), fare: s.double().nullable() });
  const table = await createTable(storage, fields, { type: 'copy-on-write', recordKey: 'id', partitionBy: 'city' });
  const row = (n, fare = 0) => ({ id: `ride-${n}`, city: 'Hanoi', fare });
  const first = await table.append(Array.from({ length: rows }, (_, n) => row(n)), { 'hoodie.parquet.page.size': 8192 });
  // A fresh encoding would use a different page size and produce different bytes.
  const next = await first.upsert([row(3, -0), row(8, null)], { 'hoodie.parquet.page.size': 1 << 20, 'hoodie.parquet.bloom.filter.enabled': true });
  const pages = async (snapshot) => {
    const [base] = await snapshot.planBaseFiles();
    const file = await ParquetFile.open(bytesSource(await storage.read(base.path)));
    const chunks = await file.storedColumns(file.groups[0], new Set(['id']));
    return chunks.get('id')[0].bytes;
  };
  assert.equal(Buffer.compare(await pages(next), await pages(first)), 0);
  const [base] = await next.planBaseFiles();
  const columns = ['id', 'fare', '_hoodie_commit_time', '_hoodie_commit_seqno', '_hoodie_partition_path', '_hoodie_file_name', '_hoodie_record_key'];
  const found = await next.read({ columns, where: "id in ('ride-2', 'ride-3', 'ride-8')" });
  assert.deepEqual(found.map(({ fare }) => fare), [0, -0, null]);
  for (const [i, item] of found.entries()) {
    const instant = i === 0 ? first.instant : next.instant;
    assert.equal(item._hoodie_commit_time, instant);
    assert.ok(item._hoodie_commit_seqno.startsWith(`${instant}_`));
    assert.equal(item._hoodie_record_key, item.id);
    assert.equal(item._hoodie_partition_path, 'Hanoi');
    assert.equal(item._hoodie_file_name, base.path.split('/').at(-1));
  }
});
