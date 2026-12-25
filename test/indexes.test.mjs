import assert from 'node:assert/strict';
import { describe, test } from 'node:test';
import { createTable, MemoryStorage, openTable, s } from '../dist/index.js';

const schema = s.struct({ id: s.string(), name: s.string().nullable(), n: s.integer(), at: s.timestamp() });
const row = (n) => ({ id: `k${n}`, name: n % 10 === 9 ? null : `Name ${n % 7}`, n, at: BigInt(n) * 86_400_000_000n });
const rows = Array.from({ length: 60 }, (_, n) => row(n));
const separate = { 'hoodie.parquet.small.file.limit': 0 };
const numbers = (list) => list.map(({ n }) => n).sort((left, right) => left - right);

/** A table with six files. `files` has those that were read since it was cleared. */
async function build(options = {}) {
  const storage = new MemoryStorage();
  const files = new Set();
  const read = storage.read.bind(storage);
  storage.read = (key, ...rest) => {
    if (!key.startsWith('.hoodie')) {files.add(key);}
    return read(key, ...rest);
  };
  let table = await createTable(storage, schema, { recordKey: 'id', uniqueKeys: true, ...options });
  for (let from = 0; from < 60; from += 10) {table = await table.append(rows.slice(from, from + 10), separate);}
  const count = async (one, where) => {
    files.clear();
    return [numbers(await one.read({ where })), files.size];
  };
  return { table, storage, files, count };
}

for (const type of ['copy-on-write', 'merge-on-read']) {
  describe(`indexes of a ${type} table`, { concurrency: true }, () => {
    test('are listed by the names that they get', async () => {
      let { table } = await build({ type });
      assert.deepEqual((await table.indexes()).map(({ name, type: kind }) => [name, kind]), [['column_stats', 'column-stats']]);
      table = await table.createIndex({ type: 'record' });
      table = await table.createIndex({ type: 'secondary', column: 'name' });
      table = await table.createIndex({ type: 'expression', column: 'name', function: 'upper', name: 'big' });
      table = await table.createIndex({ type: 'bloom' });
      const found = new Map((await table.indexes()).map((index) => [index.name, index]));
      assert.deepEqual([...found.keys()].sort(), ['big', 'bloom_filters', 'column_stats', 'name', 'record_index']);
      assert.deepEqual(found.get('record_index'), { name: 'record_index', type: 'record', columns: ['id'], scope: 'table' });
      assert.deepEqual(found.get('column_stats').columns, ['id', 'name', 'n', 'at']);
      assert.deepEqual([found.get('big').function, found.get('big').using, found.get('big').columns], ['upper', 'column-stats', ['name']]);
      await assert.rejects(table.createIndex({ type: 'record' }), { code: 'INVALID_OPERATION' });
      table = await table.dropIndex('name');
      table = await table.dropIndex('bloom');
      assert.deepEqual((await table.indexes()).map(({ name }) => name).sort(), ['big', 'column_stats', 'record_index']);
      await assert.rejects(table.dropIndex('name'), { code: 'INVALID_OPERATION' });
    });

    test('a record index finds the file of a key', async () => {
      const { table, files, count } = await build({ type, recordIndex: true });
      assert.deepEqual(await count(table, "id = 'k33'"), [[33], 1]);
      assert.deepEqual(await count(table, "id = 'k99'"), [[], 0]);
      files.clear();
      assert.equal((await table.get('k15')).n, 15);
      assert.equal(files.size, 1);
      const next = await (await table.upsert([{ ...row(33), n: 1033 }, row(70)])).delete({ keys: ['k15'] });
      assert.deepEqual([(await next.get('k33')).n, (await next.get('k70')).n, await next.get('k15')], [1033, 70, undefined]);
      assert.equal((await next.read()).length, 60);
    });

    test('a secondary index finds the files of a value, also after changes', async () => {
      const { table, count } = await build({ type, recordIndex: true });
      const indexed = await table.createIndex({ type: 'secondary', column: 'n' });
      assert.deepEqual(await count(indexed, 'n in (5, 25)'), [[5, 25], 2]);
      const next = await (await indexed.update({ where: 'n = 5', values: { n: 500 } })).delete({ where: 'n = 25' });
      assert.deepEqual([(await count(next, 'n = 5'))[0], (await count(next, 'n = 500'))[0], (await count(next, 'n = 25'))[0]], [[], [500], []]);
    });

    test('indexes of a column inside of another one', async () => {
      const nested = s.struct({ id: s.string(), part: s.string(), place: s.struct({ zip: s.string().nullable(), no: s.integer() }).nullable() });
      const at = (id, zip, no) => ({ id, part: id, place: zip === undefined ? null : { zip, no } });
      const storage = new MemoryStorage();
      const table = await (await createTable(storage, nested, { type, recordKey: 'id', partitionBy: 'part', uniqueKeys: true, recordIndex: true }))
        .append([at('a', 'ab1', 1), at('b', 'cd2', 2), at('c', null, 3), at('d')]);
      const indexed = await (await table.createIndex({ type: 'secondary', column: 'place.no' })).createIndex({ type: 'expression', column: 'place.zip', function: 'upper' });
      const next = await indexed.upsert([at('b', 'ef3', 7), at('e', 'gh4', 2)]);
      const read = storage.read.bind(storage);
      const files = new Set();
      storage.read = (key, ...rest) => {
        if (!key.startsWith('.hoodie')) {files.add(key.split('/')[0]);}
        return read(key, ...rest);
      };
      for (const [where, ids] of [['place.no = 2', ['e']], ['place.no = 7', ['b']], ["upper(place.zip) = 'AB1'", ['a']], ["upper(place.zip) = 'EF3'", ['b']]]) {
        files.clear();
        assert.deepEqual((await next.read({ where })).map(({ id }) => id), ids, where);
        assert.deepEqual([...files], ids, where);
      }
    });

    test('an expression index skips files by the results of a function', async () => {
      const { table, count } = await build({ type });
      const where = "substring(id, 2, 1) = '3'";
      const found = [3, ...rows.filter(({ n }) => n >= 30 && n < 40).map(({ n }) => n)];
      assert.deepEqual(await count(table, where), [found, 6]);
      const indexed = await table.createIndex({ type: 'expression', column: 'id', function: 'substring', options: { pos: 2, len: 1 } });
      assert.deepEqual(await count(indexed, where), [found, 2]);
      const later = await indexed.append([row(300)], separate);
      assert.deepEqual(await count(later, where), [[...found, 300], 3]);
      const bloom = await table.createIndex({ type: 'expression', column: 'id', function: 'upper', using: 'bloom' });
      assert.deepEqual(await count(bloom, "upper(id) = 'K42'"), [[42], 1]);
    });

    test('are built from rows that are there, and give the same rows as without', async () => {
      const { table, storage } = await build({ type });
      const changed = await (await table.upsert(rows.slice(0, 30).map((one) => ({ ...one, n: one.n + 200 })))).delete({ where: 'n = 45' });
      const all = await changed.read();
      let indexed = await changed.createIndex({ type: 'record' });
      for (const options of [{ type: 'secondary', column: 'name' }, { type: 'bloom' }, { type: 'expression', column: 'name', function: 'length' }]) {indexed = await indexed.createIndex(options);}
      const plain = await openTable(storage, { metadataTable: false });
      for (const where of ["name = 'Name 3'", 'name is null', 'n > 210 and n < 215', 'length(name) = 6', "id in ('k1', 'k45', 'k50')"]) {
        assert.deepEqual(numbers(await indexed.read({ where })), numbers(await plain.read({ where })), where);
      }
      assert.equal(all.length, 59);
    });
  });
}

test('indexes that the table cannot have are refused', async () => {
  const table = await createTable(new MemoryStorage(), schema, {});
  await assert.rejects(table.createIndex({ type: 'record' }), /recordKey/u);
  await assert.rejects(table.createIndex({ type: 'secondary', column: 'n' }), /recordKey/u);
  await assert.rejects(table.createIndex({ type: 'expression', column: 'other', function: 'upper' }), /other/u);
  await assert.rejects(table.createIndex({ type: 'expression', column: 'name', function: 'unheard' }), /unheard/u);
  await assert.rejects(table.createIndex({ type: 'column-stats', columns: ['other'] }), /other/u);
  await assert.rejects(table.createIndex({ type: 'other' }), { code: 'INVALID_ARGUMENT' });
});

test('a record index per partition has a place for partitions without rows, as Spark expects', async () => {
  const setting = { 'hoodie.metadata.record.level.index.enable': true };
  const storage = new MemoryStorage();
  const empty = await createTable(storage, schema, { recordKey: 'id', partitionBy: 'name', ...setting });
  const table = await (await empty.append([{ ...row(1), name: 'x' }, { ...row(2), name: 'y' }], setting)).deletePartitions(['x'], setting);
  const places = () => [...new Set(storage.keys().flatMap((key) => /record_index\/\.?(record-index-.-\d+)/u.exec(key)?.[1] ?? []))].sort();
  const next = await (await table.append([{ ...row(3), name: 'z' }], setting)).restore(table.instant, setting);
  assert.deepEqual([(await next.indexes()).find(({ type }) => type === 'record').scope, places()], ['partition', ['record-index-x-0000', 'record-index-y-0000']]);
  assert.deepEqual(numbers(await (await next.append([{ ...row(4), name: 'x' }], setting)).read()), [2, 4]);
});
