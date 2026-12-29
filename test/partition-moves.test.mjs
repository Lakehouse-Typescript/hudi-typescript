import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createTable, MemoryStorage, openTable, s } from '../dist/index.js';

const schema = s.struct({ id: s.string(), city: s.string(), fare: s.integer() });
const row = (id, city, fare) => ({ id, city, fare });
const original = [row('a', 'rome', 10), row('b', 'oslo', 20), row('c', 'oslo', 30)];
const settings = { recordKey: 'id', partitionBy: 'city', 'hoodie.index.type': 'BUCKET', 'hoodie.bucket.index.num.buckets': 1 };
const keys = ['a', 'b', 'c'];
const byId = (rows) => rows.sort((a, b) => a.id.localeCompare(b.id));

for (const type of ['copy-on-write', 'merge-on-read']) {
  for (const swap of [false, true]) {
    test(`${type} keeps one file group per bucket when moving ${swap ? 'in both directions' : 'into an occupied partition'}`, async () => {
      const storage = new MemoryStorage();
      const empty = await createTable(storage, schema, { ...settings, type, changeDataCapture: swap });
      const first = await empty.append(original);
      const [{ completionTime: since }] = await first.history();
      const calls = [];
      const moved = await first.update(swap ? {
        where: 'fare < 30',
        values: ({ id, fare }) => {
          calls.push(id);
          return { city: id === 'a' ? 'oslo' : 'rome', fare: fare + 1 };
        },
      } : { where: "id = 'a'", values: { city: 'oslo', fare: 11 } });
      if (swap) {assert.deepEqual(calls.sort(), ['a', 'b']);}
      const expected = [row('a', 'oslo', 11), swap ? row('b', 'rome', 21) : original[1], original[2]];
      const opened = await openTable(storage);
      assert.deepEqual(byId(await moved.read()), expected);
      assert.deepEqual(await opened.getAll(keys), expected);
      assert.deepEqual(await opened.get({ id: 'b', city: 'oslo' }), swap ? undefined : original[1]);
      assert.deepEqual(byId(await opened.read({ since })), expected.slice(0, swap ? 2 : 1));
      const changes = await Array.fromAsync(opened.changes({ since }), ({ op, before, after }) => [op, before ?? after]);
      assert.deepEqual(changes.filter(([op]) => op === 'delete').map(([, data]) => data.id).sort(), swap ? ['a', 'b'] : ['a']);
      assert.deepEqual(changes.filter(([op]) => op === 'insert').map(([, data]) => data.id).sort(), swap ? ['a', 'b'] : ['a']);
      if (type === 'copy-on-write') {
        const files = await opened.planBaseFiles();
        assert.equal(files.filter(({ partition }) => partition === 'oslo').length, 1);
      }
      const newer = [row('a', 'oslo', 50), expected[1], row('c', 'oslo', 55)];
      const changed = await opened.upsert([newer[0], newer[2]]);
      assert.deepEqual(byId(await changed.read()), newer);
      const gone = await changed.delete({ keys });
      assert.deepEqual(await gone.read(), []);
      if (type === 'merge-on-read') {assert.deepEqual(await (await gone.compact()).read(), []);}
      assert.deepEqual(await first.getAll(keys), original);
      assert.deepEqual(await (await gone.asOf(moved.instant)).getAll(keys), expected);
    });
  }
}

for (const type of ['copy-on-write', 'merge-on-read']) {
  test(`${type} finds existing keys in a bucket split by an earlier writer`, async () => {
    const options = { ...settings, type, 'hoodie.metadata.enable': false };
    const storage = new MemoryStorage();
    const other = new MemoryStorage();
    const first = await (await createTable(storage, schema, options)).append(original.slice(1));
    const extra = await (await createTable(other, schema, options)).append([row('a', 'oslo', 10)]);
    // Reproduce two live group IDs for bucket zero in the same partition.
    const file = other.keys().find((key) => key.startsWith('oslo/') && key.endsWith('.parquet'));
    await storage.create(file.replace(extra.instant, first.instant), await other.read(file));
    const opened = await openTable(storage);
    const all = [row('a', 'oslo', 10), ...original.slice(1)];
    assert.deepEqual(byId(await opened.read()), all);
    assert.deepEqual(await opened.getAll(keys), all);
    const rows = ['a', 'b', 'c', 'd'].map((id, index) => row(id, 'oslo', index + 40));
    const changed = await opened.upsert(rows);
    assert.deepEqual(byId(await changed.read()), rows);
    assert.deepEqual(await changed.getAll(rows), rows);
    assert.deepEqual(await (await changed.delete({ keys: rows })).read(), []);
  });
}

test('a bucket delete takes every occurrence when two partitions had the same key', async () => {
  const empty = await createTable(new MemoryStorage(), schema, { ...settings, type: 'merge-on-read' });
  const first = await empty.append([original[0], row('a', 'oslo', 20), original[2]]);
  const moved = await first.update({ where: "city = 'rome'", values: { city: 'oslo' } });
  assert.deepEqual((await moved.getAll(['a'])).map(({ fare }) => fare).sort(), [10, 20]);
  const changed = await moved.upsert([row('a', 'oslo', 42)]);
  assert.deepEqual((await changed.getAll(['a'])).map(({ fare }) => fare), [42, 42]);
  const next = await changed.delete({ keys: ['a'] });
  assert.deepEqual(await next.read(), [original[2]]);
  assert.deepEqual(await (await next.compact()).read(), [original[2]]);
});

for (const type of ['copy-on-write', 'merge-on-read']) {
  for (const [index, options] of [['files', {}], ['records', { recordIndex: true }], ['buckets', settings]]) {
    test(`${type} handles a delete marker and partition change together with ${index}`, async () => {
      const storage = new MemoryStorage();
      const marked = s.struct({ id: s.string(), city: s.string(), _hoodie_is_deleted: s.boolean() });
      const empty = await createTable(storage, marked, { type, recordKey: 'id', partitionBy: 'city', ...options });
      const rows = original.map(({ id, city }) => ({ id, city, _hoodie_is_deleted: false }));
      const first = await empty.append(rows);
      const [{ completionTime: since }] = await first.history();
      const next = await first.update({ where: "id <> 'c'", values: { city: 'oslo', _hoodie_is_deleted: true } });
      assert.deepEqual(await next.read(), [rows[2]]);
      assert.deepEqual(await (await openTable(storage)).getAll(keys), [rows[2]]);
      const changes = await Array.fromAsync(next.changes({ since }), ({ op, before }) => [op, before.id]);
      assert.deepEqual(changes.sort(), [['delete', 'a'], ['delete', 'b']]);
      const compacted = type === 'merge-on-read' ? await next.compact() : next;
      assert.deepEqual(await compacted.read(), [rows[2]]);
      const restored = await compacted.upsert(rows.slice(0, 2));
      assert.deepEqual(await restored.getAll(keys), rows);
      assert.deepEqual(await (await restored.asOf(first.instant)).getAll(keys), rows);
    });
  }
}
