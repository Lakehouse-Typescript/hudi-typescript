import assert from 'node:assert/strict';
import { before, describe, test } from 'node:test';
import { createTable, getHudiErrorCode, MemoryStorage, openTable, s } from '../dist/index.js';

const schema = s.struct({
  id: s.string(), city: s.string(), n: s.integer().nullable(), fare: s.double(), at: s.timestamp(), name: s.string().nullable(), place: s.struct({ zip: s.string().nullable() }).nullable(),
});
const cities = ['amsterdam', 'berlin', 'chennai'];
const at = (n) => BigInt(Date.UTC(2024, n % 12, 1 + n % 28, n % 24)) * 1000n;
const rows = Array.from({ length: 300 }, (_, n) => ({
  id: `k${String(n).padStart(3, '0')}`, city: cities[n % 3], n: n % 7 === 0 ? null : n, fare: n / 4, at: at(n), name: n % 5 === 0 ? null : `Name ${n % 10}`,
  place: n % 11 === 0 ? null : { zip: n % 13 === 0 ? null : String(1000 + n) },
}));
const ids = (list) => list.map(({ id }) => id).sort();

/** Counts the bytes that are read of data files. */
function counted(storage) {
  const files = new Set();
  const methods = Object.fromEntries(['list', 'stat', 'create', 'replace', 'remove', 'removeDirectory', 'readVersioned', 'replaceVersion'].map((name) => [name, storage[name].bind(storage)]));
  return { files, storage: { ...methods, location: storage.location, read(key, ...rest) {if (!key.startsWith('.hoodie/')) {files.add(key);} return storage.read(key, ...rest);} } };
}

test('like takes every character as itself, apart from % and _', async () => {
  const signs = [...Array.from({ length: 95 }, (_, index) => String.fromCharCode(32 + index)), '\n', 'é', '😀'];
  const table = await (await createTable(new MemoryStorage(), s.struct({ id: s.string() }), { name: 'signs', recordKey: 'id' })).append(signs.map((sign) => ({ id: `a${sign}b` })));
  for (const sign of signs) {
    const pattern = ['%', '_', '\\'].includes(sign) ? `\\${sign}` : sign;
    assert.deepEqual(await table.read({ where: { op: 'like', column: 'id', value: `%${pattern}b` } }), [{ id: `a${sign}b` }], sign);
  }
  assert.equal((await table.read({ where: { op: 'like', column: 'id', value: 'a_b' } })).length, signs.length);
});

describe('filters', () => {
  let table;
  before(async () => {
    const empty = await createTable(new MemoryStorage(), schema, { type: 'merge-on-read', recordKey: 'id', partitionBy: 'city' });
    const half = await empty.append(rows.slice(0, 200).map((row) => ({ ...row, fare: -1 })));
    table = await (await half.append(rows.slice(200))).upsert(rows.slice(0, 200));
  });
  const { zip, name } = { zip: (row) => row.place?.zip ?? null, name: (row) => row.name };
  const known = (value, test) => value !== null && test(value);
  const cases = [
    ['n > 100', (r) => known(r.n, (n) => n > 100)],
    ['not n > 100', (r) => known(r.n, (n) => n <= 100)],
    ['n is null', (r) => r.n === null],
    ['n is not null and n <= 3', (r) => known(r.n, (n) => n <= 3)],
    ['100 < n', (r) => known(r.n, (n) => n > 100)],
    ['n between 10 and 20', (r) => known(r.n, (n) => n >= 10 && n <= 20)],
    ['n not between 10 and 290', (r) => known(r.n, (n) => n < 10 || n > 290)],
    ['n in (1, 2, 500)', (r) => r.n === 1 || r.n === 2],
    ['n not in (1, 2)', (r) => known(r.n, (n) => n !== 1 && n !== 2)],
    ['n not in (1, null)', () => false],
    ['n = null', () => false],
    ["city = 'berlin' and fare < 10.5", (r) => r.city === 'berlin' && r.fare < 10.5],
    ["city <> 'berlin' or name = 'Name 1'", (r) => r.city !== 'berlin' || r.name === 'Name 1'],
    ["name like 'Name _' and name not like '%9'", (r) => known(name(r), (text) => !text.endsWith('9'))],
    ["place.zip >= '1290'", (r) => known(zip(r), (text) => text >= '1290')],
    ['place.zip is null', (r) => zip(r) === null],
    ["at >= timestamp '2024-12-01 00:00:00'", (r) => r.at >= BigInt(Date.UTC(2024, 11, 1)) * 1000n],
    ["upper(name) = 'NAME 3'", (r) => r.name === 'Name 3'],
    ["substring(name, 1, 4) = 'Name'", (r) => r.name !== null],
    ['length(city) = 6', (r) => r.city === 'berlin'],
    ['month(at) = 5 and day(at) < 10', (r) => {const day = new Date(Number(r.at / 1000n)); return day.getUTCMonth() === 4 && day.getUTCDate() < 10;}],
    ["(id = 'k001' or id = 'k002') and not (id = 'k002')", (r) => r.id === 'k001'],
  ];
  for (const [text, matches] of cases) {
    test(text, async () => {
      const expected = ids(rows.filter(matches));
      assert.deepEqual(ids(await table.read({ columns: ['id'], where: text })), expected);
      assert.deepEqual(ids((await table.read({ where: text })).map((row) => row)), expected);
    });
  }

  const objects = [
    [{ op: 'gt', column: 'n', value: 100 }, 'n > 100'], [{ op: 'in', column: 'city', values: ['berlin'] }, "city = 'berlin'"],
    [{ op: 'starts-with', column: 'name', value: 'Name 1' }, "name like 'Name 1%'"], [{ op: 'not', predicate: { op: 'is-null', column: 'n' } }, 'n is not null'],
    [{ op: 'or', predicates: [{ op: 'eq', column: 'n', value: 1 }, { op: 'lt', column: 'fare', value: 1 }] }, 'n = 1 or fare < 1'],
    [{ op: 'eq', column: 'city', function: 'upper', value: 'BERLIN' }, "upper(city) = 'BERLIN'"], [{ op: 'lt', column: 'at', value: new Date(Date.UTC(2024, 1, 1)) }, "at < timestamp '2024-02-01 00:00:00'"],
  ];
  test('as objects do the same as their SQL', async () => {
    for (const [predicate, text] of objects) {assert.deepEqual(ids(await table.read({ where: predicate })), ids(await table.read({ where: text })), text);}
  });

  test('as functions see whole rows', async () => {
    assert.deepEqual(ids(await table.read({ columns: ['id'], where: (row) => row.fare === Number(row.n) / 4 && row.city === 'berlin' })), ids(rows.filter((r) => r.n !== null && r.city === 'berlin')));
  });

  test('that make no sense are refused with their place', async () => {
    for (const [where, message] of [['n >', /end/u], ['n > 1 2', /2/u], ['nothing = 1', /nothing/u], ["n = 'text'", /text/u], ["same(n) = 'A'", /same/u], [{ op: 'same', column: 'n', value: 1 }, /same/u], ["name = 'open", /open/u]]) {
      await assert.rejects(table.read({ where }), (error) => getHudiErrorCode(error) === 'INVALID_ARGUMENT' && message.test(error.message), JSON.stringify(where));
    }
  });

  test('on partitions and ranges skip files', async () => {
    const { files, storage } = counted(new MemoryStorage());
    const sizes = { 'hoodie.parquet.small.file.limit': 0 };
    let own = await createTable(storage, schema, { recordKey: 'id', partitionBy: 'city' });
    for (let from = 0; from < 300; from += 100) {own = await own.append(rows.slice(from, from + 100), sizes);}
    const read = async (where) => {
      files.clear();
      const found = await own.read({ where });
      return [found.length, files.size];
    };
    assert.deepEqual(await read('fare >= 0'), [300, 9]);
    assert.deepEqual(await read("city = 'berlin'"), [100, 3]);
    assert.deepEqual(await read("city = 'berlin' and fare >= 60"), [20, 1]);
    assert.deepEqual(await read('fare > 1000'), [0, 0]);
  });

  test('take NaN for the biggest number', async () => {
    const { files, storage } = counted(new MemoryStorage());
    const empty = await createTable(storage, s.struct({ id: s.string(), v: s.double().nullable() }), { recordKey: 'id' });
    const next = { 'hoodie.parquet.small.file.limit': 0 };
    const table = await (await (await empty.append([{ id: 'a', v: 1 }, { id: 'b', v: Number.NaN }], next)).append([{ id: 'c', v: 2 }], next)).append([{ id: 'd' }], next);
    const read = async (where) => {
      files.clear();
      return `${ids(await table.read({ where }))} ${files.size}`;
    };
    assert.deepEqual([await read('v > 100'), await read('v >= 2'), await read('v < 2'), await read('not v < 100')], ['b 1', 'b,c 2', 'a 1', 'b 1']);
    assert.equal(await read({ op: 'is-nan', column: 'v' }), 'b 2');
  });
});

describe('reads', () => {
  const small = rows.slice(0, 10);
  const create = async (options) => (await createTable(new MemoryStorage(), schema, { recordKey: 'id', ...options })).append(small);

  test('return the wanted columns in their order, and those of Hudi by name', async () => {
    const table = await create();
    const [row] = await table.read({ columns: ['fare', 'id', '_hoodie_commit_time', '_hoodie_record_key'], limit: 1 });
    assert.deepEqual(Object.entries(row), [['fare', 0], ['id', 'k000'], ['_hoodie_commit_time', table.instant], ['_hoodie_record_key', 'k000']]);
    assert.deepEqual(Object.keys((await table.read({ limit: 1 }))[0]), ['id', 'city', 'n', 'fare', 'at', 'name', 'place']);
    await assert.rejects(table.read({ columns: ['other'] }), /other/u);
  });

  test('stop after the limit', async () => {
    const table = await create();
    assert.equal((await table.read({ limit: 3 })).length, 3);
    assert.equal((await table.read({ limit: 0 })).length, 0);
    let seen = 0;
    for await (const _ of table.scan({ limit: 4 })) {seen++;}
    assert.equal(seen, 4);
  });

  test('give columns as vectors', async () => {
    const table = await create();
    const { columns, rowCount } = await table.readColumnar({ columns: ['id', 'fare', 'n'] });
    assert.equal(rowCount, 10);
    assert.ok(columns.fare instanceof Float64Array);
    assert.deepEqual([...columns.fare], small.map(({ fare }) => fare));
    assert.deepEqual(Array.from(columns.n), small.map(({ n }) => n));
    const sizes = [];
    for await (const batch of table.scanColumnar({ batchSize: 4 })) {sizes.push(batch.rowCount);}
    assert.deepEqual(sizes, [4, 4, 2]);
  });

  test('find rows by their keys', async () => {
    for (const options of [{}, { recordIndex: true, partitionBy: 'city' }]) {
      const table = await create(options);
      assert.deepEqual(await table.get('k003'), rows[3]);
      assert.equal(await table.get('k999'), undefined);
      assert.deepEqual(await table.getAll(['k004', 'k999', 'k001'], { columns: ['id'] }), [{ id: 'k004' }, { id: 'k001' }]);
    }
  });

  test('of the base files leave out the changes in log files until these are compacted', async () => {
    const table = await (await create({ type: 'merge-on-read' })).upsert([{ ...rows[0], fare: 99 }]);
    const where = "id = 'k000'";
    assert.equal((await table.read({ where }))[0].fare, 99);
    assert.equal((await table.read({ where, mode: 'read-optimized' }))[0].fare, 0);
    assert.equal((await (await table.compact()).read({ where, mode: 'read-optimized' }))[0].fare, 99);
  });

  test('check a schema of the caller', async () => {
    const storage = new MemoryStorage();
    await (await createTable(storage, schema, { recordKey: 'id' })).append(small);
    assert.equal((await (await openTable(storage, { schema })).read()).length, 10);
    await assert.rejects(openTable(storage, { schema: s.struct({ id: s.string(), more: s.string() }) }), /more/u);
    await assert.rejects(openTable(storage, { schema: s.struct({ id: s.long() }) }), /id/u);
  });

  test('of a place without a table say so', async () => {
    await assert.rejects(openTable(new MemoryStorage()), { code: 'TABLE_NOT_FOUND' });
  });
});

for (const type of ['copy-on-write', 'merge-on-read']) {
  describe(`the past of a ${type} table`, () => {
    const columns = s.struct({ id: s.string(), n: s.integer() });
    const build = async (options = {}, storage = new MemoryStorage()) => {
      const one = await (await createTable(storage, columns, { type, recordKey: 'id', ...options })).upsert([{ id: 'a', n: 1 }, { id: 'b', n: 1 }]);
      const two = await one.upsert([{ id: 'a', n: 2 }, { id: 'c', n: 2 }]);
      return two.delete({ keys: ['b'] });
    };
    const short = (list) => list.map(({ id, n }) => `${id}${n}`).sort().join(' ');

    test('is there for every commit, by instant and by time', async () => {
      const table = await build();
      const [three, two, one] = await table.history();
      const states = await Promise.all([one, two, three].map(async ({ instant }) => short(await (await table.asOf(instant)).read())));
      assert.deepEqual(states, ['a1 b1', 'a2 b1 c2', 'a2 c2']);
      assert.equal(short(await (await table.asOf(new Date(Date.now() + 1000))).read()), 'a2 c2');
      await assert.rejects(table.asOf('2001-01-01'), { code: 'SNAPSHOT_UNAVAILABLE' });
      await assert.rejects(table.asOf('yesterday'), { code: 'INVALID_ARGUMENT' });
      const next = await (await table.asOf(one.instant)).upsert([{ id: 'x', n: 1 }]);
      assert.equal(short(await next.read()), 'a2 c2 x1', 'writes go to the newest state');
    });

    for (const changeDataCapture of [false, true]) {
      test(`shows each change ${changeDataCapture ? 'from the files for that' : 'by comparing files'}`, async () => {
        const table = await build({ changeDataCapture });
        const seen = [];
        let last;
        for await (const { op, before: old, after, completionTime } of table.changes()) {
          seen.push(`${op} ${old ? short([old]) : '-'} ${after ? short([after]) : '-'}`);
          last = completionTime;
        }
        assert.deepEqual(seen.slice(0, 2).sort(), ['insert - a1', 'insert - b1']);
        assert.deepEqual(seen.slice(2, 4).sort(), ['insert - c2', 'update a1 a2']);
        assert.deepEqual(seen.slice(4), ['delete b1 -']);
        const more = await table.upsert([{ id: 'a', n: 3 }]);
        const next = [];
        for await (const { op, after } of more.changes({ since: last, columns: ['n'] })) {next.push([op, after]);}
        assert.deepEqual(next, [['update', { n: 3 }]]);
      });
    }

    test('ends where a clean removed its files', async () => {
      let table = await build({ 'hoodie.clean.commits.retained': 1 });
      const [oldest] = (await table.history()).slice(-1);
      for (let n = 0; n < 4; n++) {table = await table.upsert([{ id: 'a', n: 10 + n }]);}
      if (type === 'merge-on-read') {table = await (await table.compact()).upsert([{ id: 'a', n: 20 }]); table = await (await table.compact()).clean({ retainCommits: 1 });}
      await assert.rejects(async () => (await table.asOf(oldest.instant)).read(), { code: 'SNAPSHOT_UNAVAILABLE' });
    });
  });
}

test('a positional merge can skip the record key unless the scan needs it', async () => {
  let bytes = 0;
  const storage = new class extends MemoryStorage {
    async read(key, ...args) {
      const data = await super.read(key, ...args);
      if (key.endsWith('.parquet') && !key.startsWith('.hoodie/')) {bytes += data.length;}
      return data;
    }
  }();
  // Keep the key column large enough for separate range reads.
  const trip = (n, fare = n, ts = 2) => ({ id: `${'x'.repeat(200)}-${n}`, fare, ts });
  const fields = s.struct({ id: s.string(), fare: s.integer(), ts: s.integer() });
  const table = await createTable(storage, fields, { type: 'merge-on-read', recordKey: 'id', orderingFields: 'ts' });
  const first = await table.append(Array.from({ length: 5000 }, (_, n) => trip(n)), { 'hoodie.parquet.compression.codec': 'uncompressed' });
  const changed = await first.upsert([trip(2, 99, 3), trip(3, 88, 1)]);
  bytes = 0;
  const fares = await changed.read({ columns: ['fare'] });
  const projected = bytes;
  assert.deepEqual(fares.slice(1, 4), [{ fare: 1 }, { fare: 99 }, { fare: 3 }]);
  bytes = 0;
  const keyed = await changed.read({ columns: ['fare', '_hoodie_record_key'] });
  assert.ok(bytes > projected);
  assert.deepEqual(keyed[2], { fare: 99, _hoodie_record_key: trip(2).id });
  const mixed = await changed.upsert([trip(4, 42, 4)], { 'hoodie.write.record.positions': false });
  assert.deepEqual((await mixed.read({ columns: ['fare'] })).slice(2, 5), [{ fare: 99 }, { fare: 3 }, { fare: 42 }]);
});

test('a damaged committed log cannot turn an update into an older value', async () => {
  const storage = new MemoryStorage();
  const table = await createTable(storage, s.struct({ id: s.string(), fare: s.double() }), { type: 'merge-on-read', recordKey: 'id' });
  const first = await table.upsert([{ id: 'a', fare: 4.5 }]);
  const updated = await first.upsert([{ id: 'a', fare: 5 }]);
  const [, previous] = await updated.history();
  const key = storage.keys().find((name) => !name.startsWith('.hoodie/') && name.includes('.log.'));
  assert.ok(key);
  const bytes = await storage.read(key);
  const bad = bytes.slice();
  bad[bad.length - 1] ^= 1;
  await storage.replace(key, bad);
  await assert.rejects((await openTable(storage)).read(), { code: 'CORRUPT_DATA' });
  for (const contents of [bad, bytes.slice(0, -1), bytes.slice(0, 3), bytes.slice(0, 0)]) {
    await storage.replace(key, contents);
    const reopened = await openTable(storage, { metadataTable: false });
    assert.deepEqual(await (await reopened.asOf(previous.instant)).read(), [{ id: 'a', fare: 4.5 }]);
    await assert.rejects(reopened.read(), { code: 'CORRUPT_DATA' });
  }
  for (const contents of [bytes, new Uint8Array([...bytes, ...bytes.slice(0, 17)])]) {
    await storage.replace(key, contents);
    assert.deepEqual(await (await openTable(storage, { metadataTable: false })).read(), [{ id: 'a', fare: 5 }]);
  }
});

test('a broken change log cannot drop committed change events', async () => {
  const storage = new MemoryStorage();
  const table = await createTable(storage, s.struct({ id: s.string(), n: s.integer() }), { recordKey: 'id', changeDataCapture: true });
  const first = await table.upsert([{ id: 'a', n: 1 }]);
  const updated = await first.upsert([{ id: 'a', n: 2 }]);
  const key = storage.keys().find((name) => name.endsWith('.cdc'));
  assert.ok(key);
  const bytes = await storage.read(key);
  bytes[bytes.length - 1] ^= 1;
  await storage.replace(key, bytes);
  await assert.rejects(Array.fromAsync(updated.changes()), { code: 'CORRUPT_DATA' });
});
