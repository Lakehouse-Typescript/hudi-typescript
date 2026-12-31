import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { MemoryStorage } from '../dist/memory-storage.js';
import { s } from '../dist/schema-builder.js';
import { createTable } from '../dist/table.js';

const schema = s.struct({ id: s.string(), n: s.integer(), ts: s.long() });
const create = (options) => createTable(new MemoryStorage(), schema, { recordKey: 'id', orderingFields: 'ts', ...options });
const row = (id, n, ts = 1n) => ({ id, n, ts });
const sorted = (rows) => rows.map(({ id, n }) => `${id} ${n}`).sort();

it('keeps the original metadata when a custom merge declines a logged delete', async () => {
  const merge = (older, newer) => newer ?? row(older.id, older.n, older.ts);
  const table = await createTable(new MemoryStorage(), schema, { type: 'merge-on-read', recordKey: 'id', merge });
  const first = await table.upsert([row('a', 1)]);
  const [{ completionTime: since }] = await first.history();
  const next = await first.upsert([row('a', 2)], { deleteWhen: () => true });
  const columns = ['n', '_hoodie_commit_time', '_hoodie_commit_seqno', '_hoodie_file_name', '_hoodie_partition_path'];
  assert.deepEqual(await next.get('a', { columns }), await first.get('a', { columns }));
  assert.deepEqual(await Array.fromAsync(next.changes({ since })), []);
});

for (const type of ['copy-on-write', 'merge-on-read']) {
  describe(`incremental reads of a ${type} table`, () => {
    it('stops buffered rows, columnar batches and changes as soon as the reader aborts', async () => {
      const empty = await create({ type });
      const table = await empty.upsert([row('a', 1), row('b', 2), row('c', 3)]);
      for (const start of [
        (signal) => table.scan({ signal }),
        (signal) => table.scan({ signal, limit: 1 }),
        (signal) => table.scanColumnar({ signal, batchSize: 1 }),
        (signal) => table.scanColumnar({ signal, limit: 1 }),
        (signal) => table.changes({ signal }),
      ]) {
        const controller = new AbortController();
        const stream = start(controller.signal);
        assert.equal((await stream.next()).done, false);
        const reason = new Error('reader stopped');
        controller.abort(reason);
        await assert.rejects(stream.next(), (error) => error === reason);
        assert.equal((await stream.next()).done, true);
      }
      const reason = new Error('already stopped');
      await assert.rejects(empty.changes({ signal: AbortSignal.abort(reason) }).next(), (error) => error === reason);
    });

    it('honors cancellation from a predicate or the final progress update', async () => {
      const table = await (await create({ type })).upsert([row('a', 1), row('b', 2)]);
      for (const method of ['read', 'readColumnar']) {
        for (const callback of ['where', 'onProgress']) {
          const controller = new AbortController();
          const reason = new Error(callback);
          let calls = 0;
          const stop = () => {calls++; controller.abort(reason); return true;};
          await assert.rejects(table[method]({ signal: controller.signal, [callback]: stop }), (error) => error === reason);
          assert.equal(calls, 1);
        }
      }
    });

    it('reports cancellation during planning even when there are no files to read', async () => {
      const empty = await create({ type });
      for (const start of [
        (signal) => empty.scan({ signal }).next(),
        (signal) => empty.scanColumnar({ signal }).next(),
        (signal) => empty.read({ signal }),
        (signal) => empty.readColumnar({ signal }),
        (signal) => empty.changes({ signal }).next(),
      ]) {
        const controller = new AbortController();
        const pending = start(controller.signal);
        const reason = new Error('cancelled during planning');
        controller.abort(reason);
        await assert.rejects(pending, (error) => error === reason);
      }
    });

    it('returns the rows that commits in a range wrote, as they were at its end', async () => {
      const first = await (await create({ type })).upsert([row('a', 1), row('b', 1), row('c', 1)]);
      const second = await first.upsert([row('b', 2, 2n), row('d', 2, 2n)]);
      const third = await second.upsert([row('b', 3, 3n)]);
      const [last, middle, start] = await third.history();
      assert.deepEqual(sorted(await third.read({ since: 'earliest' })), ['a 1', 'b 3', 'c 1', 'd 2']);
      assert.deepEqual(sorted(await third.read({ since: start.completionTime })), ['b 3', 'd 2']);
      assert.deepEqual(sorted(await third.read({ since: start.completionTime, until: middle.completionTime })), ['b 2', 'd 2']);
      assert.deepEqual(sorted(await third.read({ since: 'earliest', until: start.completionTime })), ['a 1', 'b 1', 'c 1']);
      assert.deepEqual(await third.read({ since: last.completionTime }), []);
    });

    it('skips late rows that lose to a base row or an earlier update', async () => {
      const first = await (await create({ type })).upsert([row('a', 10, 10n), row('b', 1), row('c', 1)]);
      const second = await first.upsert([row('b', 20, 20n)]);
      const [start] = await second.history();
      const third = await second.upsert([row('a', 5, 5n), row('b', 15, 15n), row('c', 2, 2n)]);
      assert.deepEqual(sorted(await third.read()), ['a 10', 'b 20', 'c 2']);
      assert.deepEqual(await third.read({ since: start.completionTime, columns: ['id', 'n'] }), [{ id: 'c', n: 2 }]);
    });

    it('keeps the key and commit when a custom merge returns only data columns', async () => {
      const merge = (older, newer) => older && newer ? row(newer.id, older.n + newer.n, newer.ts) : newer;
      const table = await createTable(new MemoryStorage(), schema, { type, recordKey: 'id', merge });
      const first = await table.upsert([row('a', 1)]);
      const second = await first.upsert([row('a', 2)]);
      const [start] = await second.history();
      const third = await second.upsert([row('a', 4)]);
      assert.deepEqual(await third.read({ since: start.completionTime }), [row('a', 7)]);
      assert.deepEqual(await third.get('a'), row('a', 7));
      const changes = await Array.fromAsync(third.changes({ since: start.completionTime }), ({ op, before, after }) => [op, before, after]);
      assert.deepEqual(changes, [['update', row('a', 3), row('a', 7)]]);
      const columns = ['n', '_hoodie_commit_seqno', '_hoodie_record_key', '_hoodie_commit_time'];
      const [merged] = await third.read({ columns });
      assert.equal(merged._hoodie_record_key, 'a');
      assert.equal(merged._hoodie_commit_time, third.instant);
      assert.ok(merged._hoodie_commit_seqno.startsWith(third.instant + '_'));
      const latest = type === 'merge-on-read' ? await third.compact() : third;
      assert.deepEqual(await latest.get('a', { columns }), merged);
      assert.deepEqual(await (await latest.delete({ keys: ['a'] })).read(), []);
    });

    it('uses the new commit even when a custom merge copies the old row', async () => {
      const merge = (older, newer) => older && newer ? { ...older, n: older.n + newer.n } : newer;
      const table = await createTable(new MemoryStorage(), schema, { type, recordKey: 'id', merge });
      const first = await table.upsert([row('a', 1)]);
      const next = await first.upsert([row('a', 2)]);
      const columns = ['_hoodie_commit_time', 'n'];
      assert.deepEqual(await next.read({ columns }), [{ _hoodie_commit_time: next.instant, n: 3 }]);
    });

    it('starts at commits that are in the archive', async () => {
      const settings = { 'hoodie.clean.commits.retained': 1, 'hoodie.keep.min.commits': 2, 'hoodie.keep.max.commits': 3 };
      for (const tableVersion of [8, 9]) {
        let table = await create({ type, tableVersion, ...settings });
        for (let n = 0; n < 9; n++) {table = await table.upsert([row(`k${n}`, n), ...n % 3 === 2 ? [row('k0', n, BigInt(n))] : []]);}
        const commits = (await table.history({ archived: true })).filter(({ action }) => action !== 'clean').reverse();
        const active = (await table.history()).filter(({ action }) => action !== 'clean');
        assert.equal(commits.length, 9);
        assert.ok(active.length < 9);
        for (const [index, { completionTime }] of commits.entries()) {
          // The last commit with k0 is number 8, and it wrote the file anew without changing the other rows.
          const wanted = Array.from({ length: 8 - index }, (_, more) => `k${index + 1 + more} ${index + 1 + more}`);
          assert.deepEqual(sorted(await table.read({ since: completionTime })), [...index < 8 ? ['k0 8'] : [], ...wanted].sort(), `version ${tableVersion}, after commit ${index}`);
        }
      }
    });

    it('keeps rows with the same key apart', async () => {
      const first = await (await create({ type })).append([row('a', 1), row('a', 2), row('b', 1), row('b', 2), row('c', 1)]);
      const [start] = await first.history();
      const second = await first.update({ values: { ts: 5n }, where: "id = 'a'" });
      const third = await second.delete({ where: "id = 'b'" });
      assert.deepEqual(sorted(await third.read()), ['a 1', 'a 2', 'c 1']);
      assert.deepEqual(sorted(await third.read({ since: 'earliest' })), ['a 1', 'a 2', 'c 1']);
      assert.deepEqual(sorted(await third.read({ since: start.completionTime })), ['a 1', 'a 2']);
    });

    for (const [mode, options] of [
      ['with meta columns', {}], ['with change logs', { changeDataCapture: true }], ['without meta columns', { 'hoodie.populate.meta.fields': false }],
    ]) {
      it(`tracks updates and deletes of individual rows with the same key ${mode}`, async () => {
        const first = await (await create({ type, ...options })).append([row('a', 1), row('b', 4), row('a', 2), row('a', 3)]);
        const [{ completionTime: since }] = await first.history();
        const second = await first.update({ where: 'n = 2', values: { n: 20 } });
        const third = await second.delete({ where: 'n = 1' });
        const [{ completionTime: until }] = await third.history();
        const last = await third.delete({ where: 'n = 3' });
        const changes = (range) => Array.fromAsync(last.changes({ since, ...range }), ({ op, before, after }) => [op, before, after]);
        assert.deepEqual(await changes({ columns: ['n'], until }), [
          ['update', { n: 2 }, { n: 20 }], ['delete', { n: 1 }, null],
        ]);
        assert.deepEqual(await changes({ since: until }), [['delete', row('a', 3), null]]);
        if (options.changeDataCapture) {
          // A projection with meta columns has to reconstruct the change even when the writer logged both images.
          const image = (n) => ({ n, _hoodie_record_key: 'a' });
          assert.deepEqual(await changes({ columns: ['n', '_hoodie_record_key'] }), [
            ['update', image(2), image(20)], ['delete', image(1), null], ['delete', image(3), null],
          ]);
        }
      });
    }

    it('reports only the moved occurrence of a repeated key, with the delete first', async () => {
      const fields = s.struct({ id: s.string(), city: s.string(), n: s.integer() });
      const table = await createTable(new MemoryStorage(), fields, { type, recordKey: 'id', partitionBy: 'city' });
      const first = await table.append([1, 2, 3].map((n) => ({ id: 'a', city: 'Hanoi', n })));
      const [{ completionTime: since }] = await first.history();
      const moved = await first.update({ where: 'n = 2', values: { city: 'Berlin' } });
      const changes = await Array.fromAsync(moved.changes({ since, columns: ['city', 'n'] }), ({ op, before, after }) => [op, before, after]);
      assert.deepEqual(changes, [['delete', { city: 'Hanoi', n: 2 }, null], ['insert', null, { city: 'Berlin', n: 2 }]]);
    });

    it('leaves unchanged duplicates out of a mixed update and delete without meta columns', async () => {
      const fields = s.struct({ id: s.string(), n: s.long(), _hoodie_is_deleted: s.boolean() });
      const table = await createTable(new MemoryStorage(), fields, { type, recordKey: 'id', 'hoodie.populate.meta.fields': false });
      const first = await table.append([1n, 2n, 3n, 4n, 4n].map((n) => ({ id: 'a', n, _hoodie_is_deleted: false })));
      const [{ completionTime: since }] = await first.history();
      const next = await first.update({ where: 'n in (2, 3)', values: ({ n }) => n === 3n ? { _hoodie_is_deleted: true } : { n: 20n } });
      const changes = await Array.fromAsync(next.changes({ since, columns: ['n'] }), ({ op, before, after }) => [op, before, after]);
      assert.deepEqual(changes, [['delete', { n: 3n }, null], ['update', { n: 2n }, { n: 20n }]]);
    });

    it('keeps sequence numbers distinct across row groups after a delete', async () => {
      const schema = s.struct({ id: s.string(), n: s.integer(), _hoodie_is_deleted: s.boolean() });
      const table = await createTable(new MemoryStorage(), schema, { type, recordKey: 'id', 'hoodie.parquet.block.size': 1 });
      const first = await table.append(Array.from({ length: 202 }, (_, n) => ({ id: 'a', n, _hoodie_is_deleted: false })));
      // With 100 rows per group the delete shifts the last update of the first group back by one.
      const next = await first.update({
        where: 'n in (1, 99, 100)', values: ({ n }) => n === 1 ? { _hoodie_is_deleted: true } : { n: n * 10 },
      });
      const rows = await next.read({ columns: ['_hoodie_commit_seqno'], where: 'n >= 990' });
      assert.equal(new Set(rows.map((row) => row._hoodie_commit_seqno)).size, 2);
      const [{ completionTime: since }] = await next.history();
      const last = await next.delete({ where: 'n = 990' });
      assert.deepEqual(await Array.fromAsync(last.changes({ since, columns: ['n'] }), ({ op, before }) => [op, before]), [['delete', { n: 990 }]]);
    });
  });
}
