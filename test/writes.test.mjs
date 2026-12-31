import assert from 'node:assert/strict';
import { describe, test } from 'node:test';
import { createTable, MemoryStorage, openTable, s } from '../dist/index.js';

const schema = s.struct({ id: s.string(), city: s.string(), n: s.integer(), ts: s.long() });
const row = (id, city, n, ts = 1n) => ({ id, city, n, ts });
const start = [row('a', 'x', 1), row('b', 'x', 2), row('c', 'y', 3), row('d', 'y', 4)];
const sorted = (rows) => rows.map(({ id, city, n }) => `${id} ${city} ${n}`).sort();
const contents = async (table) => {
  const rows = sorted(await table.read());
  assert.deepEqual(sorted(await (await openTable(storages.get(table.location))).read()), rows);
  return rows;
};
const storages = new Map();
let made = 0;
async function create(options, columns = schema) {
  const storage = new MemoryStorage(`memory:/writes/${++made}`);
  storages.set(storage.location, storage);
  return createTable(storage, columns, options);
}
const refused = (code, message) => (error) => {
  assert.equal(error.code, code);
  assert.match(error.message, message);
  return true;
};

for (const type of ['copy-on-write', 'merge-on-read']) {
  describe(`writes to a ${type} table`, { concurrency: true }, () => {
    const filled = async (options = {}) => (await create({ type, recordKey: 'id', partitionBy: 'city', orderingFields: 'ts', ...options })).append(start);

    test('return a new object and leave the old one as it is', async () => {
      const first = await filled();
      const second = await first.upsert([row('a', 'x', 10, 2n)]);
      assert.deepEqual(sorted(await first.read()), ['a x 1', 'b x 2', 'c y 3', 'd y 4']);
      assert.deepEqual(await contents(second), ['a x 10', 'b x 2', 'c y 3', 'd y 4']);
      assert.notEqual(first.instant, second.instant);
    });

    test('of streams take any iterable', async () => {
      const table = await create({ type, recordKey: 'id' });
      async function* stream() {for (let n = 0; n < 5000; n++) {yield row(String(n), 'x', n);}}
      const next = await table.append(stream());
      assert.equal((await next.read({ columns: ['id'] })).length, 5000);
      const more = await next.append(new Set([row('z', 'x', 1)]));
      assert.equal((await more.read({ columns: ['id'] })).length, 5001);
    });

    test('without rows make no commit', async () => {
      const table = await filled();
      for (const next of [await table.append([]), await table.upsert([]), await table.delete({ keys: ['nobody'] }), await table.delete({ where: 'n > 99' })]) {
        assert.equal(next.instant, table.instant);
      }
    });

    test('append leaves out or refuses keys that are there', async () => {
      const table = await filled();
      const dropped = await table.append([row('a', 'x', 9), row('e', 'x', 5)], { duplicates: 'drop' });
      assert.deepEqual(await contents(dropped), ['a x 1', 'b x 2', 'c y 3', 'd y 4', 'e x 5']);
      await assert.rejects(dropped.append([row('a', 'x', 9)], { duplicates: 'fail' }), refused('INVALID_OPERATION', /keys/u));
      await assert.rejects(dropped.append([row('f', 'x', 1), row('f', 'x', 2)], { duplicates: 'fail' }), refused('INVALID_OPERATION', /same key/u));
      assert.equal((await (await dropped.append([row('a', 'x', 9)])).read({ where: "id = 'a'" })).length, 2);
    });

    test('upsert keeps the row with the higher ordering value', async () => {
      const table = await (await filled()).upsert([row('a', 'x', 10, 5n), row('b', 'x', 20, 0n), row('e', 'z', 1), row('e', 'z', 2, 9n), row('e', 'z', 3, 8n)]);
      assert.deepEqual(await contents(table), ['a x 10', 'b x 2', 'c y 3', 'd y 4', 'e z 2']);
    });

    test('a delete takes rows away whatever their ordering value is', async () => {
      const ranked = s.struct({ id: s.string(), rank: s.integer() });
      const table = await (await createTable(new MemoryStorage(), ranked, { type, recordKey: 'id', orderingFields: 'rank' }))
        .append([{ id: 'a', rank: 5 }, { id: 'b', rank: 0 }, { id: 'c', rank: -3 }, { id: 'd', rank: 7 }]);
      const next = await table.delete({ keys: ['a', 'b', 'c'] });
      assert.deepEqual(await next.read(), [{ id: 'd', rank: 7 }]);
      const again = await next.append([{ id: 'c', rank: -9 }]);
      const lower = await again.upsert([{ id: 'c', rank: -10 }, { id: 'd', rank: 0 }]);
      assert.deepEqual((await lower.read()).map(({ rank }) => rank).sort((x, y) => x - y), [-9, 7]);
    });

    test('a row that says it is deleted goes by its ordering value, unless that is zero', async () => {
      const marked = s.struct({ id: s.string(), rank: s.integer().nullable(), _hoodie_is_deleted: s.boolean().nullable() });
      const row = (id, rank, isDeleted = null) => ({ id, rank, _hoodie_is_deleted: isDeleted });
      const table = await (await createTable(new MemoryStorage(), marked, { type, recordKey: 'id', orderingFields: 'rank' }))
        .append(['a', 'b', 'c', 'd'].map((id) => row(id, 5)));
      const next = await table.upsert([row('a', 9, true), row('b', 2, true), row('c', 0, true), row('d', null, true)]);
      assert.deepEqual((await next.read()).map(({ id }) => id), ['b']);
    });

    test('upsert without an ordering column takes the last row', async () => {
      const table = await (await filled({ orderingFields: undefined })).upsert([row('a', 'x', 10, 0n), row('a', 'x', 11, 0n)]);
      assert.deepEqual(await contents(table), ['a x 11', 'b x 2', 'c y 3', 'd y 4']);
    });

    test('upsert can delete', async () => {
      const table = await (await filled()).upsert([row('a', 'x', -1, 2n), row('b', 'x', 5, 2n), row('new', 'x', -1, 2n)], { deleteWhen: ({ n }) => n < 0 });
      assert.deepEqual(await contents(table), ['b x 5', 'c y 3', 'd y 4']);
      assert.deepEqual(await contents(await table.upsert([row('a', 'x', 7, 3n)])), ['a x 7', 'b x 5', 'c y 3', 'd y 4']);
    });

    test('upsert looks for a key in its partition, or in the whole table with a record index', async () => {
      const apart = await (await filled()).upsert([row('a', 'y', 10, 2n)]);
      assert.deepEqual(await contents(apart), ['a x 1', 'a y 10', 'b x 2', 'c y 3', 'd y 4']);
      const settings = { recordIndex: true, 'hoodie.index.type': 'RECORD_INDEX', 'hoodie.record.index.update.partition.path': true };
      const moved = await (await filled(settings)).upsert([row('a', 'y', 10, 2n)], settings);
      assert.deepEqual(await contents(moved), ['a y 10', 'b x 2', 'c y 3', 'd y 4']);
      assert.deepEqual(await moved.get('a'), row('a', 'y', 10, 2n));
    });

    test('filters use the stored city when a global index keeps the original folder', async () => {
      const first = await filled({ recordIndex: true });
      const changed = row('a', 'z', 10, 2n);
      const next = await first.upsert([changed], { 'hoodie.record.index.update.partition.path': false });
      const table = await openTable(storages.get(next.location));
      assert.deepEqual(await table.read({ columns: ['_hoodie_partition_path'], where: "id = 'a'" }), [{ _hoodie_partition_path: 'x' }]);
      assert.deepEqual(await table.read({ where: "city = 'z'" }), [changed]);
      assert.deepEqual(await table.read({ where: "city = 'x'" }), [start[1]]);
      const fewer = await table.delete({ where: "city = 'z'" });
      assert.deepEqual(await contents(fewer), ['b x 2', 'c y 3', 'd y 4']);
      assert.deepEqual(await (await fewer.asOf(next.instant)).read({ where: "city = 'z'" }), [changed]);
    });

    test('a filter finds a changed partition column without metadata', async () => {
      const table = await filled({ 'hoodie.metadata.enable': false });
      const next = await table.upsert([row('a', 'z', 10, 2n)], {
        'hoodie.index.type': 'GLOBAL_SIMPLE', 'hoodie.simple.index.update.partition.path': false,
      });
      const updated = await next.update({ where: "city = 'z'", values: { n: 11 } });
      assert.deepEqual(await contents(updated), ['a z 11', 'b x 2', 'c y 3', 'd y 4']);
    });

    test('update changes rows by a filter, also to another partition', async () => {
      const table = await filled();
      const next = await table.update({ where: 'n >= 2', values: ({ n }) => ({ n: n * 10 }) });
      assert.deepEqual(await contents(next), ['a x 1', 'b x 20', 'c y 30', 'd y 40']);
      const moved = await next.update({ where: { op: 'eq', column: 'id', value: 'b' }, values: { city: 'z' } });
      assert.deepEqual(await contents(moved), ['a x 1', 'b z 20', 'c y 30', 'd y 40']);
      const all = await moved.update({ values: { n: 0 } });
      assert.deepEqual(await contents(all), ['a x 0', 'b z 0', 'c y 0', 'd y 0']);
      await assert.rejects(all.update({ values: { id: 'same' } }), refused('INVALID_ARGUMENT', /id/u));
      await assert.rejects(all.update({ values: { other: 1 } }), refused('INVALID_ARGUMENT', /other/u));
    });

    test('delete goes by a filter or by keys', async () => {
      const table = await filled();
      assert.deepEqual(await contents(await table.delete({ where: ({ n }) => n % 2 === 0 })), ['a x 1', 'c y 3']);
      const next = await (await table.latest()).delete({ keys: ['c', 'nobody'] });
      assert.deepEqual(await contents(next), ['a x 1']);
      await assert.rejects(next.delete({}), refused('INVALID_ARGUMENT', /where or keys/u));
    });

    for (const [index, settings] of [
      ['files', {}],
      ['buckets', { 'hoodie.index.type': 'BUCKET', 'hoodie.bucket.index.num.buckets': 2 }],
      ['partitioned records', { 'hoodie.metadata.record.level.index.enable': true }],
    ]) {
      test(`getAll respects each key's partition with ${index}`, async () => {
        const table = await (await create({ type, recordKey: 'id', partitionBy: 'city', ...settings }))
          .append([...start, row('a', 'y', 5)], settings);
        const a = { id: 'a', city: 'y' };
        assert.deepEqual(await table.getAll([a, 'b', a, 'absent'], { columns: ['n'] }), [{ n: 5 }, { n: 2 }]);
        assert.deepEqual(await table.getAll([a, 'b', 'a']), [row('a', 'y', 5), start[1], start[0]]);
      });

      test(`delete respects each key's partition with ${index}`, async () => {
        const table = await (await create({ type, recordKey: 'id', partitionBy: 'city', ...settings }))
          .append([...start, row('a', 'y', 5), row('b', 'y', 6)], settings);
        const next = await table.delete({ keys: ['b', { id: 'a', city: 'x' }, { id: 'c', city: 'x' }], ...settings });
        assert.deepEqual(await contents(next), ['a y 5', 'c y 3', 'd y 4']);
      });
    }

    test('a mixed delete validates partition values before writing', async () => {
      const table = await filled();
      await assert.rejects(table.delete({ keys: ['b', { id: 'a', city: 123 }] }), refused('INVALID_ARGUMENT', /city/u));
      assert.deepEqual(await contents(table), sorted(start));
    });

    test('a table-wide record index still finds keys that changed partitions', async () => {
      const table = await filled({ recordIndex: true });
      const keys = [{ id: 'c', city: 'x' }, 'b'];
      assert.deepEqual(await table.getAll(keys), [start[2], start[1]]);
      assert.deepEqual(await contents(await table.delete({ keys })), ['a x 1', 'd y 4']);
    });

    for (const kind of ['float', 'double']) {
      test(`batched writes and key lookups distinguish signed zero in ${kind} partitions`, async () => {
        const fields = s.struct({ id: s.string(), p: s[kind](), n: s.integer() });
        const table = await create({ type, recordKey: 'id', partitionBy: 'p' }, fields);
        const pair = [{ id: 'a', p: 0, n: 1 }, { id: 'a', p: -0, n: 2 }];
        const inserted = await table.upsert(pair);
        const reopened = await openTable(storages.get(table.location));
        assert.deepEqual(await reopened.getAll(pair.toReversed()), pair.toReversed());
        assert.deepEqual(await reopened.get(pair[1]), pair[1]);
        const updated = await inserted.upsert([{ ...pair[1], n: 3 }, { ...pair[0], n: 4 }]);
        assert.deepEqual(await updated.getAll(pair), [{ ...pair[0], n: 4 }, { ...pair[1], n: 3 }]);
        assert.deepEqual(await (await updated.delete({ keys: pair })).read(), []);
      });
    }

    test('newlines in a partition and a key do not join distinct rows', async () => {
      const table = await create({ type, recordKey: 'id', partitionBy: 'city', 'hoodie.datasource.write.partitionpath.urlencode': false });
      const pair = [row('b\nc', 'a', 1), row('c', 'a\nb', 2)];
      const inserted = await table.upsert(pair);
      assert.deepEqual(await contents(inserted), sorted(pair));
      assert.deepEqual(await inserted.getAll(pair), pair);
      assert.deepEqual(await contents(await inserted.delete({ keys: pair })), []);
    });

    test('overwrite replaces the table or the partitions of the rows', async () => {
      const table = await (await filled()).overwrite([row('e', 'x', 5)], { partitions: 'written' });
      assert.deepEqual(await contents(table), ['c y 3', 'd y 4', 'e x 5']);
      assert.deepEqual(await contents(await table.overwrite([row('f', 'w', 6)])), ['f w 6']);
    });

    test('deletePartitions takes folder names and objects', async () => {
      const table = await (await filled()).append([row('e', 'z', 5)]);
      const next = await table.deletePartitions(['x', { city: 'z' }]);
      assert.deepEqual(await contents(next), ['c y 3', 'd y 4']);
      assert.deepEqual(await contents(await next.append([row('g', 'x', 7)])), ['c y 3', 'd y 4', 'g x 7']);
    });

    test('are told in the history, with the texts of the caller', async () => {
      const table = await (await filled()).upsert([row('a', 'x', 10, 2n), row('e', 'x', 5)], { metadata: { 'stream.offset': '17' } });
      const [last, first] = await table.history();
      assert.deepEqual([last.operation, last.rowsInserted, last.rowsUpdated, last.extraMetadata['stream.offset']], ['upsert', 1, 1, '17']);
      assert.deepEqual([first.rowsInserted, first.instant < last.instant], [4, true]);
      assert.equal(last.instant, table.instant);
    });

    test('stop when the signal aborts, and leave the table as it was', async () => {
      const table = await filled();
      const controller = new AbortController();
      const reason = new Error('enough');
      async function* stream() {yield row('e', 'x', 1); controller.abort(reason); yield row('f', 'x', 1);}
      await assert.rejects(table.append(stream(), { signal: controller.signal }), (error) => error === reason || error.cause === reason);
      assert.deepEqual(await contents(await table.latest()), sorted(start));
    });

    test('of rows that do not fit are refused before anything is written', async () => {
      const table = await filled();
      const files = storages.get(table.location).keys();
      for (const [bad, message] of [[{ id: 'e', city: 'x', ts: 1n }, /n/u], [row('e', 'x', 1.5), /n/u], [row('e', 'x', 2 ** 31), /n/u], [row(null, 'x', 1), /id/u]]) {
        await assert.rejects(table.append([bad]), refused('INVALID_ARGUMENT', message));
      }
      assert.deepEqual(storages.get(table.location).keys(), files);
    });
  });

  test(`rows without a key can be appended to a ${type} table and deleted by a filter`, async () => {
    const table = await (await create({ type, partitionBy: 'city' })).append([...start, ...start]);
    assert.equal((await table.read()).length, 8);
    await assert.rejects(table.upsert([row('a', 'x', 1)]), refused('INVALID_OPERATION', /recordKey/u));
    assert.deepEqual(await contents(await table.delete({ where: "city = 'x'" })), ['c y 3', 'c y 3', 'd y 4', 'd y 4']);
  });

  test(`a merge function of the caller joins rows of a ${type} table`, async () => {
    const merge = (older, newer) => older && newer ? { ...newer, n: older.n + newer.n } : newer;
    const table = await create({ type, recordKey: 'id', merge });
    const twice = await (await table.upsert([row('a', 'x', 1)])).upsert([row('a', 'x', 2), row('b', 'x', 5)]);
    assert.deepEqual(sorted(await twice.read()), ['a x 3', 'b x 5']);
    const again = await openTable(storages.get(table.location), { merge });
    assert.deepEqual(sorted(await again.read()), ['a x 3', 'b x 5']);
    const more = await again.upsert([row('a', 'x', 4)]);
    assert.deepEqual(sorted(await more.read()), ['a x 7', 'b x 5']);
    const without = await openTable(storages.get(table.location));
    await assert.rejects(type === 'merge-on-read' ? without.read() : without.upsert([row('a', 'x', 1)]), refused('UNSUPPORTED_FEATURE', /merge function/u));
  });
}

test('rows of a bucket index stay in the file of their hash', async () => {
  const table = await create({ recordKey: 'id', type: 'merge-on-read', 'hoodie.index.type': 'BUCKET', 'hoodie.bucket.index.num.buckets': 4 });
  const rows = Array.from({ length: 40 }, (_, n) => row(`k${n}`, 'x', n));
  const next = await (await table.append(rows)).upsert(rows.map((one) => ({ ...one, n: one.n + 100 })));
  assert.deepEqual(sorted(await next.read()), sorted(rows.map((one) => ({ ...one, n: one.n + 100 }))));
  const groups = new Set((await next.read({ columns: ['_hoodie_file_name'] })).map((one) => one._hoodie_file_name.slice(0, 8)));
  assert.deepEqual([...groups].sort(), ['00000000', '00000001', '00000002', '00000003']);
});

test('every type comes back as it was written', async () => {
  const columns = s.struct({
    id: s.string(), flag: s.boolean(), long: s.long(), float: s.float(), money: s.decimal(12, 2), day: s.date(), at: s.timestamp(), ms: s.timestampMillis(),
    local: s.timestampNtz(), time: s.time(), uuid: s.uuid(), bytes: s.binary(), fixed: s.fixed(2), list: s.array(s.integer().nullable()),
    map: s.map(s.string()), nested: s.struct({ a: s.integer(), b: s.string().nullable() }), json: s.variant(), vector: s.vector(3), maybe: s.string().nullable(),
  });
  const given = {
    id: '1', flag: true, long: 2n ** 60n, float: 0.5, money: '1234.50', day: '2024-02-29', at: 1709164800123456n, ms: 1709164800123000n,
    local: 5n, time: 3_600_000_000n, uuid: '123e4567-e89b-42d3-a456-426614174000', bytes: new Uint8Array([1, 2]), fixed: new Uint8Array([3, 4]), list: [1, null, 3],
    map: new Map([['k', 'v']]), nested: { a: 1, b: null }, json: { deep: [1, 'two', null, true] }, vector: new Float32Array([1, 2, 3]), maybe: null,
  };
  for (const type of ['copy-on-write', 'merge-on-read']) {
    const table = await (await create({ type, recordKey: 'id' }, columns)).upsert([given]);
    const [got] = await table.read();
    assert.deepEqual(got, given);
    const [changed] = await (await table.upsert([{ ...given, at: new Date(1000), day: new Date(0), long: 7, map: { x: 'y' } }])).read();
    assert.deepEqual(changed, { ...given, at: 1_000_000n, day: '1970-01-01', long: 7n, map: new Map([['x', 'y']]) });
  }
});
