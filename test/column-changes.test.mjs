import assert from 'node:assert/strict';
import { describe, test } from 'node:test';
import { MemoryStorage } from '../dist/memory-storage.js';
import { MetadataTable } from '../dist/metadata-table.js';
import { s } from '../dist/schema-builder.js';
import { parseSchemaHistory } from '../dist/schema-evolution.js';
import { createTable, openTable } from '../dist/table.js';
import { decodeUtf8, encodeUtf8 } from '../dist/text.js';

const schema = s.struct({
  id: s.string(), city: s.string(), n: s.integer(), note: s.string().nullable(), ts: s.long(),
  at: s.struct({ lat: s.double().nullable(), name: s.string().nullable() }).nullable(),
});
const rows = [
  { id: '1', city: 'x', n: 5, note: 'aa', ts: 1n, at: { lat: 1.5, name: 'p' } },
  { id: '2', city: 'x', n: 50, note: null, ts: 1n, at: null },
  { id: '3', city: 'y', n: 7, note: 'zz', ts: 1n, at: { lat: null, name: 'q' } },
];

async function filled(options = {}) {
  const storage = new MemoryStorage();
  const empty = await createTable(storage, schema, { name: 'trips', recordKey: 'id', partitionBy: 'city', orderingFields: 'ts', ...options });
  return { storage, table: await empty.append(rows) };
}

const names = (table) => table.schema.fields.map(({ name }) => name);
const ids = async (table, where) => (await table.read({ where })).map(({ id }) => id).sort();
const newestSchemas = async (storage) => {
  const newest = (await historyFiles(storage)).sort().at(-1);
  return parseSchemaHistory(decodeUtf8(await storage.read(`.hoodie/.schema/${newest}`)));
};
const historyFiles = async (storage) => (await storage.list('.hoodie/.schema')).map(({ name }) => name);

for (const type of ['copy-on-write', 'merge-on-read']) {
  describe(`columns of a ${type} table`, () => {
    test('change inside of lists and maps', async () => {
      const part = s.struct({ x: s.integer(), y: s.string() });
      const nested = s.struct({ id: s.string(), list: s.array(part), map: s.map(part), ts: s.long() });
      const value = (x) => ({ x, y: `v${x}` });
      const table = await (await createTable(new MemoryStorage(), nested, { type, recordKey: 'id', orderingFields: 'ts' }))
        .append([{ id: '1', list: [value(1), value(2)], map: new Map([['k', value(3)]]), ts: 1n }, { id: '2', list: [], map: new Map(), ts: 1n }]);
      const renamed = await (await table.renameColumn('list.element.x', 'a')).renameColumn('map.value.y', 'b');
      const first = { id: '1', list: [{ a: 1, y: 'v1' }, { a: 2, y: 'v2' }], map: new Map([['k', { x: 3, b: 'v3' }]]), ts: 1n };
      assert.deepEqual(await renamed.read({ where: "id = '1'" }), [first]);
      const written = await renamed.upsert([{ id: '2', list: [{ a: 9, y: 'n' }], map: new Map([['z', { x: 8, b: 'm' }]]), ts: 2n }]);
      assert.deepEqual((await written.read()).sort((one, other) => one.id < other.id ? -1 : 1), [first, { id: '2', list: [{ a: 9, y: 'n' }], map: new Map([['z', { x: 8, b: 'm' }]]), ts: 2n }]);
      const dropped = await (await written.dropColumn('list.element.y')).addColumns({ 'map.value.c': s.double().nullable() });
      assert.deepEqual(await dropped.read({ where: "id = '1'" }), [{ id: '1', list: [{ a: 1 }, { a: 2 }], map: new Map([['k', { x: 3, b: 'v3', c: null }]]), ts: 1n }]);
      const wider = await dropped.changeColumn('list.element.a', { type: s.long() });
      assert.deepEqual((await wider.read({ where: "id = '1'" }))[0].list, [{ a: 1n }, { a: 2n }]);
    });

    test('are added as null, in the place that is asked for', async () => {
      const { storage, table } = await filled({ type });
      const next = await table.addColumns({ tip: s.double().nullable(), fee: s.double().nullable().doc('in euros') }, { position: { after: 'city' } });
      assert.deepEqual(names(next), ['id', 'city', 'tip', 'fee', 'n', 'note', 'ts', 'at']);
      assert.equal(next.schema.fields[3].doc, 'in euros');
      assert.deepEqual((await next.read()).map(({ tip, fee }) => [tip, fee]), [[null, null], [null, null], [null, null]]);
      const nested = await next.addColumns({ 'at.zone': s.string().nullable() });
      assert.deepEqual((await nested.read({ where: "id = '1'" }))[0].at, { lat: 1.5, name: 'p', zone: null });
      // Engines that go by column names read all of this, so there are no ids.
      assert.deepEqual(await historyFiles(storage), []);
      const [last] = await nested.history();
      assert.equal(last.operation, 'alter_schema');
    });

    test('keep their values under a new name, and filters still skip files', async () => {
      const { storage, table } = await filled({ type });
      const renamed = await table.renameColumn('note', 'remark');
      const next = await renamed.append([{ id: '4', city: 'x', n: 1, remark: 'mm', ts: 1n, at: null }]);
      assert.deepEqual((await next.read({ columns: ['id', 'remark'] })).map(({ id, remark }) => `${id} ${remark}`).sort(), ['1 aa', '2 null', '3 zz', '4 mm']);
      assert.deepEqual(await ids(next, "remark = 'aa'"), ['1']);
      assert.deepEqual(await ids(next, 'remark is null'), ['2']);
      const reads = [];
      const read = storage.read.bind(storage);
      storage.read = (key, ...rest) => {reads.push(key); return read(key, ...rest);};
      assert.deepEqual(await ids(await openTable(storage), "remark = 'zz'"), ['3']);
      storage.read = read;
      assert.deepEqual(new Set(reads.filter((key) => /^[xy]\//.test(key)).map((key) => key[0])), new Set(['y']));
    });

    test('get wider types', async () => {
      const { table } = await filled({ type });
      const long = await table.changeColumn('n', { type: s.long() });
      assert.deepEqual((await long.read({ columns: ['n'], where: "id = '2'" })), [{ n: 50n }]);
      const text = await (await long.append([{ ...rows[0], id: '4', n: 900n }])).changeColumn('n', { type: s.string() });
      assert.deepEqual(await ids(text, "n = '50'"), ['2']);
      assert.deepEqual(await ids(text, "n > '5'"), ['2', '3', '4']);
      const nested = await text.changeColumn('at.lat', { type: s.decimal(10, 2) });
      assert.equal((await nested.read({ where: "id = '1'" }))[0].at.lat, '1.50');
    });

    test('come back empty after they were dropped', async () => {
      const { table } = await filled({ type });
      const dropped = await table.dropColumn('note');
      assert.deepEqual(names(dropped), ['id', 'city', 'n', 'ts', 'at']);
      const again = await dropped.addColumns({ note: s.string().nullable() });
      assert.deepEqual(await ids(again, 'note is null'), ['1', '2', '3']);
      assert.deepEqual(await ids(again, "note = 'aa'"), []);
      const compacted = type === 'merge-on-read' ? await again.compact() : await again.cluster();
      assert.deepEqual(await ids(compacted, 'note is null'), ['1', '2', '3']);
    });

    test('are as they were in snapshots from before', async () => {
      const { storage, table } = await filled({ type });
      const next = await (await (await table.renameColumn('note', 'remark')).changeColumn('n', { type: s.double() })).dropColumn('at');
      assert.deepEqual((await next.read()).length, 3);
      const before = await openTable(storage, { asOf: table.instant });
      assert.deepEqual(names(before), names(table));
      assert.deepEqual(await before.read(), await table.read());
      const restored = await next.restore(table.instant);
      assert.deepEqual(names(restored), names(table));
      assert.deepEqual(await restored.read(), await table.read());
      assert.deepEqual(await historyFiles(storage), []);
    });
  });
}

describe('changes of columns', () => {
  test('keep every version of the schema with ids that stay', async () => {
    const { storage, table } = await filled();
    const next = await (await (await table.addColumns({ tip: s.double().nullable() })).renameColumn('note', 'remark')).append([]);
    await next.renameColumn('remark', 'comment');
    const history = await newestSchemas(storage);
    const idOf = (wanted) => history.map(({ fields }) => fields.find(({ name }) => name === wanted)?.id);
    // The first two are from before the table had ids.
    assert.equal(history.length, 4);
    assert.equal(history[3].version, '0');
    const [id] = idOf('comment');
    assert.deepEqual([idOf('comment'), idOf('remark'), idOf('note')], [[id, undefined, undefined, undefined], [undefined, id, undefined, undefined], [undefined, undefined, id, id]]);
    assert.equal(idOf('tip')[3], undefined);
  });

  test('never give a new column the id of a dropped one, which another engine may have forgotten', async () => {
    const { storage, table } = await filled();
    await table.dropColumn('at');
    const highest = Math.max(...(await newestSchemas(storage)).map(({ maxId }) => maxId));
    // Spark notes the highest id that is still there when it changes a column.
    const forgotten = highest - 3;
    for (const key of storage.keys().filter((name) => name.startsWith('.hoodie/.schema/'))) {
      // Keep 17-digit version ids exact while changing only the latest max id.
      const history = decodeUtf8(await storage.read(key));
      const changed = history.replace(`"max_column_id":${highest}`, `"max_column_id":${forgotten}`);
      assert.notEqual(changed, history);
      await storage.replace(key, encodeUtf8(changed));
    }
    const commit = storage.keys().findLast((name) => name.startsWith('.hoodie/timeline/') && name.endsWith('commit'));
    const contents = Buffer.from(await storage.read(commit)).toString('latin1');
    const spoiled = contents.replace(`"max_column_id":${highest}`, `"max_column_id":${String(forgotten).padStart(String(highest).length)}`);
    assert.notEqual(spoiled, contents);
    await storage.replace(commit, Buffer.from(spoiled, 'latin1'));
    const next = await (await openTable(storage)).addColumns({ at: s.boolean().nullable() });
    assert.deepEqual((await next.read()).map(({ at }) => at), [null, null, null]);
    const [newest] = await newestSchemas(storage);
    assert.equal(newest.fields.find(({ name }) => name === 'at').id, highest + 1);
  });

  test('replace statistics of another type, which engines cannot put together', async () => {
    const { storage, table } = await filled();
    const next = await (await table.changeColumn('n', { type: s.string() })).append([{ ...rows[0], id: '4', n: '900' }]);
    const metadata = await MetadataTable.open(next._state.snapshot.timeline);
    const [stats] = (await metadata.partitionStats(['x'], ['n'])).values();
    assert.equal(stats.get('n').min.type, 'string');
    assert.equal(stats.get('n').deleted, false);
    assert.deepEqual(await ids(await openTable(storage), "n = '50'"), ['2']);
  });

  for (const type of ['copy-on-write', 'merge-on-read']) {
    test(`leave statistics that Hudi can put together in its own order in a ${type} table`, async () => {
      const { table } = await filled({ type, 'hoodie.metadata.compact.max.delta.commits': 3, 'hoodie.parquet.small.file.limit': 0 });
      const put = (older, newer) => {
        if (newer.deleted || older.deleted || newer.tight) {return newer;}
        const kinds = [older, newer].flatMap(({ min, max }) => min ?? max ?? []).map((bound) => bound.type);
        assert.equal(new Set(kinds).size < 2, true, `bounds of ${kinds.join(' and ')}`);
        // The result is as tight as the newer record, so an older type can come back.
        return { ...newer, min: newer.min ?? older.min, max: newer.max ?? older.max };
      };
      let merged = 0;
      const check = async (one) => {
        const metadata = await MetadataTable.open(one._state.snapshot.timeline);
        for (const records of (await metadata.partitionStatsLayers(['x', 'y'], ['n'])).values()) {
          if (records.length < 2) {continue;}
          const [base, ...logs] = records;
          put(base, logs.reduce(put));
          merged++;
        }
      };
      let next = table;
      for (const [to, value] of [[s.long(), (n) => BigInt(n)], [s.double(), (n) => n + 0.5], [s.string(), (n) => `${n}`]]) {
        next = await next.changeColumn('n', { type: to });
        await check(next);
        for (let n = 0; n < 5; n++) {
          next = n % 3 === 0 ? await next.upsert([{ ...rows[n % 2], n: value(n) }]) : await next.append([{ ...rows[0], id: `new ${n}`, n: value(n) }]);
          await check(next);
        }
      }
      assert.ok(merged > 10);
      const all = await next.read();
      for (const n of ['4', '4.5', '900']) {assert.deepEqual(await ids(next, `n = '${n}'`), all.filter((row) => row.n === n).map(({ id }) => id).sort());}
    });
  }

  test('take statistics away from a column that can have none any more', async () => {
    const left = async (table, column) => {
      const metadata = await MetadataTable.open(table._state.snapshot.timeline);
      const files = (await table._state.snapshot.slices()).flatMap(({ partition, base }) => ({ partition, name: base.name }));
      const found = [await metadata.columnStats(files, [column]), await metadata.partitionStats(['x', 'y'], [column])];
      return found.map((stats) => [...stats.values()].filter((columns) => columns.has(column)).length);
    };
    // The statistics of table version 8 have no room for these decimals.
    const wide = s.decimal(20, 4);
    const { table } = await filled({ tableVersion: 8 });
    assert.deepEqual(await left(table, 'n'), [2, 2]);
    const next = await table.changeColumn('n', { type: wide });
    assert.deepEqual(await left(next, 'n'), [0, 0]);
    assert.deepEqual(await ids(next, 'n = 50'), ['2']);
    const again = await (await next.dropColumn('note')).addColumns({ note: wide.nullable() });
    assert.deepEqual(await left(again, 'note'), [0, 0]);
    assert.deepEqual(await ids(again, 'note is null'), ['1', '2', '3']);
    const { table: bare } = await filled({ tableVersion: 8, 'hoodie.metadata.index.column.stats.enable': false });
    const changed = await bare.changeColumn('n', { type: s.long() });
    assert.deepEqual((await changed.indexes()).map(({ type }) => type), []);
    assert.deepEqual(await ids(changed, 'n = 50'), ['2']);
  });

  test('leave a table alone when nothing changes', async () => {
    const { table } = await filled();
    const next = await table.changeColumn('note', { nullable: true, type: s.string() });
    assert.equal(next.instant, table.instant);
  });

  test('are refused where the table rests on a column', async () => {
    const { table } = await filled();
    const refused = (change, code, message) => assert.rejects(change, (error) => error.code === code && message.test(error.message));
    await refused(table.dropColumn('id'), 'INVALID_OPERATION', /part of the record key/);
    await refused(table.renameColumn('city', 'town'), 'INVALID_OPERATION', /partition/);
    await refused(table.changeColumn('ts', { type: s.string() }), 'INVALID_OPERATION', /newer/);
    await refused(table.addColumns({ fee: s.double() }), 'INVALID_ARGUMENT', /nullable/);
    await refused(table.addColumns({ note: s.double().nullable() }), 'INVALID_ARGUMENT', /already/);
    await refused(table.renameColumn('note', 'N'), 'INVALID_ARGUMENT', /already/);
    await refused(table.dropColumn('nope'), 'INVALID_ARGUMENT', /no column/);
    await refused(table.changeColumn('note', { type: s.integer() }), 'INVALID_ARGUMENT', /from string to int/);
    await refused(table.changeColumn('note', { nullable: false }), 'INVALID_ARGUMENT', /nulls/);
    const indexed = await table.createIndex({ type: 'expression', column: 'note', function: 'upper' });
    await refused(indexed.renameColumn('note', 'remark'), 'INVALID_OPERATION', /Drop the index first/);
    assert.deepEqual(names(await indexed.addColumns({ fee: s.double().nullable() })).at(-1), 'fee');
  });

  test('and writes at the same time both go through', async () => {
    const { storage, table } = await filled();
    await Promise.all([
      table.addColumns({ fee: s.double().nullable() }), table.append([{ ...rows[0], id: '4' }]), table.changeColumn('n', { type: s.long() }), table.append([{ ...rows[0], id: '5' }]),
    ]);
    const end = await openTable(storage);
    assert.deepEqual((await end.read({ columns: ['id', 'n', 'fee'] })).sort((a, b) => a.id < b.id ? -1 : 1).map(({ id, n, fee }) => `${id} ${typeof n} ${fee}`),
      ['1', '2', '3', '4', '5'].map((id) => `${id} bigint null`));
  });
});
