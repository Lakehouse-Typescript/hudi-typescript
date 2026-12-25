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
