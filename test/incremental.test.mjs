import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { MemoryStorage } from '../dist/memory-storage.js';
import { s } from '../dist/schema-builder.js';
import { createTable } from '../dist/table.js';

const schema = s.struct({ id: s.string(), n: s.integer(), ts: s.long() });
const create = (options) => createTable(new MemoryStorage(), schema, { recordKey: 'id', orderingFields: 'ts', ...options });
const row = (id, n, ts = 1n) => ({ id, n, ts });
const sorted = (rows) => rows.map(({ id, n }) => `${id} ${n}`).sort();

for (const type of ['copy-on-write', 'merge-on-read']) {
  describe(`incremental reads of a ${type} table`, () => {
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

    it('includes values from before the range in a custom merge', async () => {
      const merge = (older, newer) => older && newer ? { ...newer, n: older.n + newer.n } : newer;
      const table = await createTable(new MemoryStorage(), schema, { type, recordKey: 'id', merge });
      const first = await table.upsert([row('a', 1)]);
      const second = await first.upsert([row('a', 2)]);
      const [start] = await second.history();
      const third = await second.upsert([row('a', 4)]);
      assert.deepEqual(await third.read({ since: start.completionTime }), [row('a', 7)]);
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
  });
}
