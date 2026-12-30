import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createTable, MemoryStorage, openTable, s } from 'hudi-typescript';
import { openTable as openReader } from 'hudi-typescript/browser';

const schema = s.struct({ id: s.string(), n: s.long(), city: s.string() });
const row = (n, city = 'Oslo') => ({ id: 'A', n: BigInt(n), city });
const create = (storage, options) => createTable(storage, schema, { recordKey: 'id', ...options });
const saved = page => JSON.parse(JSON.stringify(page.cursor));

for (const type of ['copy-on-write', 'merge-on-read']) {
  test(type + ' continues from an exact commit even when completion times tie', async () => {
    const storage = new MemoryStorage();
    const first = await (await create(storage, { type })).upsert([row(1)]);
    const second = await first.upsert([row(2)]);
    const [a, b] = storage.keys().filter(key => /^\.hoodie\/timeline\/\d+_\d+\.(delta)?commit$/u.test(key));
    await storage.replace(a.split('_')[0] + '_' + b.split('_')[1], await storage.read(a));
    await storage.remove(a);
    const table = await openTable(storage);
    const names = ['n'];
    const pending = table.changePage({ maxCommits: 1, columns: names });
    names[0] = 'city';
    const page = await pending;
    assert.equal(page.hasMore, true);
    assert.equal(page.cursor.commit.instant, first.instant);
    assert.deepEqual(await Array.fromAsync(page.changes, change => change.after), [{ n: 1n }]);
    const reader = await openReader(storage);
    const next = await reader.changePage({ after: saved(page), maxCommits: 1, columns: ['n'] });
    assert.equal(next.hasMore, false);
    assert.equal(next.cursor.commit.instant, second.instant);
    assert.equal(next.cursor.commit.completionTime, page.cursor.commit.completionTime);
    assert.deepEqual(await Array.fromAsync(next.changes, change => [change.op, change.before, change.after]),
      [['update', { n: 1n }, { n: 2n }]]);
    const idle = await table.changePage({ after: saved(next) });
    assert.deepEqual(idle.cursor, next.cursor);
    assert.deepEqual(idle.commits, []);
    assert.deepEqual(await Array.fromAsync(idle.changes), []);
  });

  test(type + ' limits commits, preserves all images of a move and checkpoints services with zero output', async () => {
    const storage = new MemoryStorage();
    const empty = await create(storage, { type, partitionBy: 'city' });
    const start = await empty.changePage({ after: 'latest' });
    assert.equal(start.cursor.commit, null);
    const first = await empty.upsert([row(1)]);
    const moved = await first.update({ where: "id = 'A'", values: { city: 'Paris' } });
    const changed = await moved.addColumns({ note: s.string().nullable() });
    const last = await changed.delete({ where: "id = 'A'" });
    const p = await last.changePage({ after: saved(start), maxCommits: 2 });
    assert.equal(p.hasMore, true);
    assert.deepEqual(p.commits.map(c => c.instant), [first.instant, moved.instant]);
    assert.deepEqual(await Array.fromAsync(p.changes, c => c.op), ['insert', 'delete', 'insert']);
    const service = await last.changePage({ after: saved(p), maxCommits: 1 });
    assert.equal(service.hasMore, true);
    assert.equal(service.cursor.commit.instant, changed.instant);
    assert.deepEqual(await Array.fromAsync(service.changes), []);
    const deleted = await last.changePage({ after: saved(service) });
    assert.deepEqual(await Array.fromAsync(deleted.changes, c => [c.op, c.before.city]), [['delete', 'Paris']]);
    const latest = await last.changePage({ after: 'latest' });
    assert.deepEqual(latest.cursor, deleted.cursor);
    assert.deepEqual(await Array.fromAsync(latest.changes), []);
    await assert.rejects(first.changePage({ after: saved(deleted) }), { code: 'SNAPSHOT_UNAVAILABLE' });
  });
}

test('checkpointed scans can cross the archive and reduce a backlog to whole pages', async () => {
  const storage = new MemoryStorage();
  let table = await create(storage, { 'hoodie.clean.commits.retained': 1, 'hoodie.keep.min.commits': 2,
    'hoodie.keep.max.commits': 3, 'hoodie.parquet.small.file.limit': 0 });
  for (let n = 0; n < 11; n++) {table = await table.append([{ ...row(n), id: String(n) }]);}
  const commits = (await table.history({ archived: true })).filter(c => c.action === 'commit').reverse();
  assert.ok((await table.history()).filter(c => c.action === 'commit').length < commits.length);
  let cursor;
  const ids = [], seen = [];
  for (const size of [3, 1, 4, 2, 1]) {
    const page = await table.changePage({ after: cursor, maxCommits: size });
    ids.push(...page.commits.map(c => c.instant));
    seen.push(...await Array.fromAsync(page.changes, c => c.after.id));
    cursor = saved(page);
    assert.equal(page.hasMore, ids.length < commits.length);
  }
  assert.deepEqual(ids, commits.map(c => c.instant));
  assert.deepEqual(seen, Array.from({ length: 11 }, (_, n) => String(n)));
});

test('page planning stays lazy, checks cursors and stops at an unresolved earlier write', async () => {
  const storage = new MemoryStorage();
  const table = await (await create(storage)).upsert([row(1), { ...row(2), id: 'B' }]);
  const ctrl = new AbortController();
  const read = storage.read.bind(storage);
  const calls = [];
  storage.read = (...args) => { calls.push(args[0]); return read(...args); };
  const page = await table.changePage({ signal: ctrl.signal });
  assert.deepEqual(calls.filter(key => !key.includes('/history/')), []);
  const iterator = page.changes[Symbol.asyncIterator]();
  assert.equal((await iterator.next()).done, false);
  ctrl.abort(new Error('stop reading'));
  await assert.rejects(iterator.next(), /stop reading/u);
  await assert.rejects(table.changePage({ signal: ctrl.signal }), /stop reading/u);
  for (const maxCommits of [0, -1, 1.5, Infinity]) {
    await assert.rejects(table.changePage({ maxCommits }), { code: 'INVALID_ARGUMENT' });
  }
  await assert.rejects(table.changePage({ after: { ...saved(page), table: 'other' } }), { code: 'INVALID_ARGUMENT' });
  const checkpoint = saved(page);
  checkpoint.commit.completionTime = '000';
  await assert.rejects(table.changePage({ after: checkpoint }), { code: 'SNAPSHOT_UNAVAILABLE' });
  const pending = '.hoodie/timeline/' + (BigInt(table.instant) - 1n) + '.commit.inflight';
  await storage.replace(pending, new Uint8Array());
  const fresh = await openTable(storage);
  await assert.rejects(fresh.changePage({ after: 'latest' }), { code: 'SNAPSHOT_UNAVAILABLE' });
  await storage.remove(pending);
  assert.deepEqual((await (await openTable(storage)).changePage({ after: 'latest' })).cursor, page.cursor);
});
