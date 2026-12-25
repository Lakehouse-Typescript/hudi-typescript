import assert from 'node:assert/strict';
import { describe, test } from 'node:test';
import { createTable, InProcessLockProvider, MemoryStorage, openTable, s } from '../dist/index.js';
import { decodeUtf8 } from '../dist/text.js';

const schema = s.struct({ id: s.string(), city: s.string(), n: s.integer() });
const row = (n, city = 'x') => ({ id: `k${String(n).padStart(4, '0')}`, city, n });
const many = (from, to) => Array.from({ length: to - from }, (_, index) => row(from + index, 'xy'[index % 2]));
const values = async (table, options) => (await table.read(options)).map(({ n }) => n).sort((left, right) => left - right);
const range = (from, to) => Array.from({ length: to - from }, (_, index) => from + index);
const create = async (options, storage = new MemoryStorage()) => [await createTable(storage, schema, { recordKey: 'id', ...options }), storage];
const dataFiles = (storage, kind) => storage.keys().filter((key) => !key.startsWith('.hoodie') && !key.includes('.hoodie_partition') && (!kind || key.includes(kind)));
const separate = { 'hoodie.parquet.small.file.limit': 0 };

test('compact puts log files into base files', async () => {
  const [empty, storage] = await create({ type: 'merge-on-read', partitionBy: 'city' });
  const table = await (await empty.append(many(0, 20))).update({ values: ({ n }) => ({ n: n + 100 }) });
  assert.equal(dataFiles(storage, '.log.').length, 2);
  const half = await table.compact({ partitions: ['x'] });
  assert.deepEqual(await values(half, { mode: 'read-optimized' }), [...range(0, 20).filter((n) => n % 2 === 1), ...range(100, 120).filter((n) => n % 2 === 0)]);
  const whole = await half.compact();
  assert.deepEqual(await values(whole, { mode: 'read-optimized' }), range(100, 120));
  const [last] = await whole.history();
  assert.deepEqual([last.action, last.operation], ['commit', 'compact']);
  assert.equal((await whole.compact()).instant, whole.instant, 'nothing is left to do');
});

test('cluster joins small files and sorts rows', async () => {
  const [empty, storage] = await create({});
  let table = empty;
  for (let n = 0; n < 5; n++) {table = await table.append([row(9 - n), row(n)], separate);}
  const before = new Set((await table.read({ columns: ['_hoodie_file_name'] })).map((one) => one._hoodie_file_name));
  assert.equal(before.size, 5);
  const sorted = await table.cluster({ by: 'n' });
  assert.deepEqual((await sorted.read()).map(({ n }) => n), range(0, 10));
  assert.equal(new Set((await sorted.read({ columns: ['_hoodie_file_name'] })).map((one) => one._hoodie_file_name)).size, 1);
  assert.deepEqual(await values(await sorted.asOf(table.instant)), range(0, 10));
  for (const layout of ['z-order', 'hilbert']) {assert.deepEqual(await values(await sorted.cluster({ by: ['n', 'city'], layout })), range(0, 10));}
  await assert.rejects(sorted.cluster({ by: 'other' }), { code: 'INVALID_ARGUMENT' });
  assert.ok(dataFiles(storage).length > 1, 'older files stay for a while');
});

test('settings let writes compact and cluster on their own', async () => {
  const [empty] = await create({
    type: 'merge-on-read', 'hoodie.compact.inline': true, 'hoodie.compact.inline.max.delta.commits': 2, 'hoodie.clustering.inline': true, 'hoodie.clustering.inline.max.commits': 4,
  });
  let table = await empty.append(many(0, 10));
  for (let n = 0; n < 6; n++) {table = await table.upsert([row(n, 'z')]);}
  const operations = (await table.history()).map(({ operation }) => operation);
  assert.ok(operations.includes('compact') && operations.includes('cluster'), operations.join(' '));
  assert.deepEqual(await values(table), range(0, 10));
});

test('clean keeps what the last commits need', async () => {
  const [empty, storage] = await create({ 'hoodie.clean.automatic': false });
  let table = await empty.append(many(0, 10));
  for (let n = 0; n < 5; n++) {table = await table.upsert([row(n, 'z')]);}
  assert.equal(dataFiles(storage).length, 6);
  const clean = await table.clean({ retainCommits: 2 });
  assert.equal(dataFiles(storage).length, 3);
  const [, second, third] = await table.history();
  for (const { instant } of [second, third]) {assert.equal((await (await clean.asOf(instant)).read()).length, 10);}
  await clean.clean({ retainVersions: 1 });
  assert.equal(dataFiles(storage).length, 1);
  assert.deepEqual(await values(await openTable(storage)), range(0, 10));
});

test('writes clean and archive on their own', async () => {
  const [empty, storage] = await create({ 'hoodie.clean.commits.retained': 2, 'hoodie.keep.min.commits': 3, 'hoodie.keep.max.commits': 5 });
  let table = await empty.append(many(0, 4));
  for (let n = 0; n < 12; n++) {table = await table.upsert([row(n % 4, `v${n}`)]);}
  assert.ok(dataFiles(storage).length <= 5);
  const commits = async (options) => (await table.history(options)).filter(({ action }) => action === 'commit').length;
  assert.ok(await commits() <= 6);
  assert.equal(await commits({ archived: true }), 13);
  assert.deepEqual(await values(table), range(0, 4));
});

for (const type of ['copy-on-write', 'merge-on-read']) {
  describe(`savepoints of a ${type} table`, () => {
    test('keep their files, and take the table back', async () => {
      const [empty, storage] = await create({ type, 'hoodie.clean.commits.retained': 1 });
      const table = await (await empty.append(many(0, 5))).savepoint({ comment: 'good', user: 'someone' });
      const [point] = await table.savepoints();
      assert.deepEqual([point.instant, point.comment, point.user], [table.instant, 'good', 'someone']);
      let next = table;
      for (let n = 0; n < 5; n++) {next = await next.upsert([row(n, 'z'), row(10 + n)]);}
      next = await next.clean({ retainVersions: 1 });
      assert.deepEqual(await values(await next.asOf(point.instant)), range(0, 5));
      const back = await next.restore(point.instant);
      assert.deepEqual(await values(back), range(0, 5));
      assert.deepEqual((await back.read()).map(({ city }) => city).sort(), ['x', 'x', 'x', 'y', 'y']);
      assert.deepEqual(await values(await back.append([row(77)])), [...range(0, 5), 77]);
      const without = await back.deleteSavepoint(point.instant);
      assert.deepEqual(await without.savepoints(), []);
      assert.deepEqual(await values(await openTable(storage)), [...range(0, 5), 77]);
    });
  });
}

test('a savepoint keeps the log files of its own commit', async () => {
  const [empty, storage] = await create({ type: 'merge-on-read', 'hoodie.clean.commits.retained': 1 });
  const table = await (await (await empty.append(many(0, 5))).upsert([row(1, 'z'), row(2, 'z')])).savepoint();
  // Other engines go by the names in it.
  const named = decodeUtf8(await storage.read(storage.keys().find((key) => /_\d+\.savepoint$/u.test(key))));
  assert.deepEqual(dataFiles(storage).filter((key) => !named.includes(key.slice(key.lastIndexOf('/') + 1))), []);
  assert.ok(dataFiles(storage).some((key) => key.includes('.log.')));
  const [point] = await table.savepoints();
  let next = table;
  for (let n = 0; n < 4; n++) {next = await (await next.upsert([row(n, 'w')])).compact();}
  next = await next.clean({ retainVersions: 1 });
  const cities = async (one) => (await one.read()).sort((x, y) => x.id < y.id ? -1 : 1).map(({ city }) => city);
  const saved = await cities(table);
  assert.equal(saved.filter((city) => city === 'z').length, 2);
  assert.deepEqual(await cities(await next.asOf(point.instant)), saved);
  assert.deepEqual(await cities(await next.restore(point.instant)), saved);
});

test('a restore that stops midway already reads as its target, and has to be finished', async () => {
  const lock = new InProcessLockProvider();
  for (let changes = 0; ; changes += 2) {
    const [empty, storage] = await create({ partitionBy: 'city', lock, 'hoodie.clean.commits.retained': 1 });
    const saved = await (await empty.append(many(0, 6))).savepoint();
    // The clean takes files that only the commits in between need.
    let table = await saved.upsert(many(0, 6).map((row) => ({ ...row, n: row.n + 10 })));
    for (const n of [0, 2, 4]) {table = await table.upsert([row(n, 'x')]);}
    const [before, after] = [await values(table), range(0, 6)];
    let left = changes;
    for (const name of ['create', 'replace', 'remove', 'removeDirectory', 'replaceVersion']) {
      const change = storage[name].bind(storage);
      storage[name] = (...given) => {
        if (left-- <= 0) {throw new Error('no connection');}
        return change(...given);
      };
    }
    const isDone = await table.restore(saved.instant).then(() => true, () => false);
    left = Infinity;
    const now = await openTable(storage, { lock });
    const isUnderWay = storage.keys().some((key) => key.endsWith('.restore.inflight'));
    assert.deepEqual(await values(now), isUnderWay ? after : before, `after ${changes} changes`);
    if (isDone) {break;}
    if (isUnderWay) {await assert.rejects(now.append([row(9)]), /did not finish. Run restore\('\d+'\) again/u);}
    const again = await now.restore(saved.instant);
    assert.deepEqual([await values(again), await values(await again.append([row(9)]))], [after, [...after, 9]]);
  }
});

test('upkeep that fails is told, and leaves the commit alone', async () => {
  const [empty, storage] = await create({ 'hoodie.clean.commits.retained': 1 });
  let table = await empty.append(many(0, 4));
  for (let n = 0; n < 2; n++) {table = await table.upsert([row(n, 'z')]);}
  const create_ = storage.create.bind(storage);
  storage.create = (key, contents) => {
    if (key.includes('.clean')) {throw new Error('the disk is full');}
    return create_(key, contents);
  };
  const updates = [];
  const next = await table.upsert([row(3, 'q')], { onProgress: (update) => {updates.push(update);} });
  assert.deepEqual(updates.filter(({ phase }) => phase === 'failed').map(({ operation, error }) => [operation, /disk is full/u.test(`${error.message} ${error.cause?.message}`)]), [['clean', true]]);
  assert.equal((await next.get('k0003')).city, 'q');
});
