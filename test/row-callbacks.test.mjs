import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createTable, MemoryStorage, openTable, s } from '../dist/index.js';

const invalid = { code: 'INVALID_ARGUMENT' };
const schema = s.struct({
  id: s.string(), n: s.integer(), bytes: s.binary(), fixed: s.fixed(2), image: s.blob(),
  meta: s.struct({ labels: s.array(s.string()), values: s.map(s.binary()) }),
});
function row(n, bytes = Uint8Array.of(n, n)) {
  return {
    id: String(n), n, bytes, fixed: bytes, image: { data: bytes, reference: null },
    meta: { labels: ['order'], values: new Map([['amount', bytes]]) },
  };
}
function* reused() {
  const bytes = Buffer.alloc(5).subarray(1, 3);
  yield { ...row(1, bytes.fill(1)), image: bytes };
  yield row(2, bytes.fill(2));
  bytes.fill(9);
}
function edit(record) {
  record.bytes.fill(10);
  record.fixed.fill(11);
  record.image.data.fill(12);
  record.meta.labels.push('changed');
  record.meta.values.get('amount').fill(13);
  record.meta.values.clear();
}

test('a lower ordering value rewrites the file without repeating update callbacks', async () => {
  const storage = new MemoryStorage();
  const table = await createTable(storage, schema, { type: 'merge-on-read', recordKey: 'id', orderingFields: 'n' });
  const first = await table.append([row(1), row(2), row(3), row(4)]);
  const tested = [], changed = [];
  const updated = await first.update({
    where(record) {
      tested.push(record.id);
      return tested.length !== 2;
    },
    values(record) {
      changed.push(record.id);
      return { n: record.n === 3 ? 0 : 10 + changed.length };
    },
  });
  assert.deepEqual(tested, ['1', '2', '3', '4']);
  assert.deepEqual(changed, ['1', '3', '4']);
  assert.deepEqual(await updated.read(), [{ ...row(1), n: 11 }, row(2), { ...row(3), n: 0 }, { ...row(4), n: 13 }]);
  assert.deepEqual(await first.read(), [row(1), row(2), row(3), row(4)]);
});

test('a filtered rewrite keeps the first values for each matching occurrence of a key', async () => {
  const table = await createTable(new MemoryStorage(), schema, { type: 'merge-on-read', recordKey: 'id' });
  const first = await table.append([row(1), row(2), row(3), { ...row(4), id: '2' }]);
  let calls = 0;
  const updated = await first.update({ where: "id = '2'", values: () => ({ n: 10 + ++calls }) });
  assert.equal(calls, 2);
  assert.deepEqual(await updated.read(), [row(1), { ...row(2), n: 11 }, row(3), { ...row(4), id: '2', n: 12 }]);
});

for (const operation of ['update', 'delete']) {
  test('a merge-on-read ' + operation + ' reuses the original selection among duplicates in a slice with logs', async () => {
    const storage = new MemoryStorage();
    const table = await createTable(storage, schema, { type: 'merge-on-read', recordKey: 'id' });
    const other = { ...row(3), id: '2' };
    const first = await table.append([row(1), row(2), other, row(4)]);
    const logged = await first.delete({ keys: ['1'] });
    let calls = 0;
    const where = () => ++calls === 2;
    if (operation === 'update') {await logged.update({ where, values: { n: 8 } });}
    else {await logged.delete({ where });}
    assert.equal(calls, 3);
    const reopened = await openTable(storage);
    assert.deepEqual(await reopened.read(), operation === 'update' ? [row(2), { ...other, n: 8 }, row(4)] : [row(2), row(4)]);
  });
}

for (const type of ['copy-on-write', 'merge-on-read']) {
  const start = (storage) => createTable(storage, schema, { type, recordKey: 'id' });

  test(type + ' captures write filters, nested updates and each yielded delete key', async () => {
    const table = await (await start(new MemoryStorage())).append([row(1), row(2), row(3)]);
    const where = { column: 'id', op: 'eq', value: '1' };
    const values = { n: 4, meta: row(4).meta };
    const pending = table.update({ where, values });
    where.value = '2';
    values.n = 5;
    values.meta.values.get('amount').fill(5);
    const updated = await pending;
    assert.deepEqual(await updated.read(), [{ ...row(1), n: 4, meta: row(4).meta }, row(2), row(3)]);

    function* keys() {
      const key = { id: '1' };
      yield key;
      key.id = '2';
      yield key;
      key.id = '3';
    }
    assert.deepEqual(await (await updated.delete({ keys: keys() })).read(), [row(3)]);
    assert.deepEqual(await table.read(), [row(1), row(2), row(3)]);
  });

  test(type + ' rejects an invalid result when merging duplicate keys', async () => {
    for (const merge of [() => null, () => false, () => 0, async () => row(1), async () => {throw new Error('failed');}]) {
      const table = await createTable(new MemoryStorage(), schema, { type, recordKey: 'id', merge });
      await assert.rejects(table.upsert([row(1), row(1)]), invalid);
      assert.deepEqual(await (await table.latest()).read(), []);
    }
  });

  test(type + ' reads each yielded byte range before requesting another row', async () => {
    const storage = new MemoryStorage();
    const first = await (await start(storage)).append(reused());
    assert.deepEqual(await first.read(), [row(1), row(2)]);
    async function* stream() {yield* reused();}
    const second = await first.upsert(stream());
    assert.deepEqual(await second.read(), [row(1), row(2)]);
    if (type === 'merge-on-read') {await second.compact();}
    assert.deepEqual(await (await openTable(storage)).read(), [row(1), row(2)]);
    assert.deepEqual(await first.read(), [row(1), row(2)]);
  });

  test(type + ' keeps changes to callback inputs separate from filters and stored values', async () => {
    const first = await (await start(new MemoryStorage())).append([row(1), row(2)]);
    const where = record => {edit(record); return record.id === '1';};
    assert.deepEqual(await first.read({ where }), [row(1)]);
    const updated = await first.update({ where, values(record) {
      assert.deepEqual(record, row(1));
      edit(record);
      return { n: 5 };
    } });
    assert.deepEqual(await updated.read(), [{ ...row(1), n: 5 }, row(2)]);
    const remaining = await updated.delete({ where });
    assert.deepEqual(await remaining.read(), [row(2)]);
    assert.deepEqual(await first.read(), [row(1), row(2)]);
  });

  test(type + ' rejects asynchronous or malformed row callbacks before publishing a commit', async () => {
    const storage = new MemoryStorage();
    const first = await (await start(storage)).append([row(1), row(2)]);
    const failed = async () => {throw new Error('callback failed');};
    for (const where of [async () => false, failed, () => 1, () => 'false', () => null, () => undefined]) {
      await assert.rejects(first.read({ where }), invalid);
      await assert.rejects(first.update({ where, values: { n: 9 } }), invalid);
      await assert.rejects(first.delete({ where }), invalid);
      await assert.rejects(first.upsert([row(1)], { deleteWhen: where }), invalid);
    }
    for (const values of [async () => ({ n: 9 }), failed, () => null, () => ({}), () => ({ n: undefined }), () => []]) {
      await assert.rejects(first.update({ values }), invalid);
    }
    await assert.rejects(first.update({ values: failed() }), invalid);
    await assert.rejects(first.delete({ where: r => r.id === '1' ? true : Promise.resolve(false) }), invalid);
    const reopened = await openTable(storage);
    assert.equal(reopened.instant, first.instant);
    assert.deepEqual(await reopened.read(), [row(1), row(2)]);
    assert.deepEqual(await (await reopened.delete({ where: r => r.id === '2' })).read(), [row(1)]);
  });
}
