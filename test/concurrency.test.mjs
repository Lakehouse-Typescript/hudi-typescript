import assert from 'node:assert/strict';
import { describe, test } from 'node:test';
import { createTable, InProcessLockProvider, MemoryStorage, openTable, s } from '../dist/index.js';

const schema = s.struct({ id: s.string(), city: s.string(), n: s.integer() });
const row = (id, n, city = 'x') => ({ id, city, n });
const text = async (table) => (await table.read()).map(({ id, n }) => `${id}${n}`).sort().join(' ');

for (const type of ['copy-on-write', 'merge-on-read']) {
  describe(`writers of a ${type} table at the same time`, () => {
    const create = async (options) => {
      const storage = new MemoryStorage();
      const table = await createTable(storage, schema, { type, recordKey: 'id', partitionBy: 'city', ...options });
      await table.append([row('a', 1), row('b', 1), row('c', 1, 'y')]);
      return storage;
    };

    test('all get their rows in', async () => {
      const storage = await create();
      const tables = await Promise.all(Array.from({ length: 6 }, () => openTable(storage)));
      await Promise.all(tables.map((table, index) => index % 2 === 0 ? table.append([row(`n${index}`, index)]) : table.upsert([row(index === 1 ? 'a' : 'c', index, index === 1 ? 'x' : 'y'), row(`n${index}`, index)])));
      const last = await openTable(storage);
      const rows = new Map((await last.read()).map(({ id, n }) => [id, n]));
      assert.deepEqual([...rows.keys()].sort(), ['a', 'b', 'c', 'n0', 'n1', 'n2', 'n3', 'n4', 'n5']);
      assert.equal(rows.get('a'), 1);
      assert.ok([3, 5].includes(rows.get('c')));
      assert.equal((await last.history()).filter(({ action }) => action.endsWith('commit')).length, 7);
    });

    /** Runs a write that waits for another one before its commit. */
    const meanwhile = async (storage, options, write, other) => {
      let calls = 0;
      async function* rows(list) {
        if (calls++ === 0) {await other(await openTable(storage));}
        yield* list;
      }
      return write(await openTable(storage, options), rows);
    };

    test('do a write again whose rows another one changed', async () => {
      const storage = await create();
      const counts = [];
      const table = await openTable(storage);
      const next = await table.update({
        where: "id = 'a'",
        values: ({ n }) => {
          counts.push(n);
          return { n: n + 10 };
        },
        onProgress: () => {},
      });
      assert.equal(await text(next), 'a11 b1 c1');
      const both = await Promise.all([1, 2, 3].map(async (by) => (await openTable(storage)).update({ where: "id = 'a'", values: ({ n }) => ({ n: n + by }) })));
      assert.equal(await text(await both[0].latest()), 'a17 b1 c1');
    });

    test('tell a conflict when they may not try again', async () => {
      const storage = await create();
      const results = await Promise.allSettled([1, 2, 3].map(async (by) =>
        (await openTable(storage, { 'hoodie.write.num.retries.on.conflict.failures': 0 })).update({ where: "id = 'a'", values: ({ n }) => ({ n: n + by }) })));
      const failed = results.filter(({ status }) => status === 'rejected').map(({ reason }) => reason);
      assert.ok(failed.every(({ code, name }) => code === 'COMMIT_CONFLICT' && name === 'HudiCommitConflictError'));
      const sum = results.reduce((total, { status }, index) => total + (status === 'fulfilled' ? index + 1 : 0), 1);
      assert.equal(await text(await openTable(storage)), `a${sum} b1 c1`);
    });

    test('leave a stream alone that changes other rows', async () => {
      const storage = await create();
      const next = await meanwhile(storage, {}, (table, rows) => table.append(rows([row('new', 5, 'z')])), (table) => table.upsert([row('a', 2)]));
      assert.equal(await text(next), 'a2 b1 c1 new5');
    });

    test('can compact and cluster in the meantime', async () => {
      const storage = await create();
      const service = async (table) => type === 'merge-on-read' ? table.compact() : table.cluster({ by: 'n' });
      await (await openTable(storage)).upsert([row('a', 2)]);
      const other = await openTable(storage);
      await Promise.all([service(other), ...[3, 4, 5].map(async (n) => (await openTable(storage)).upsert([row(`m${n}`, n, 'z')]))]);
      assert.equal(await text(await openTable(storage)), 'a2 b1 c1 m33 m44 m55');
    });

    test('share a lock of the caller', async () => {
      const lock = new InProcessLockProvider();
      let held = 0;
      let most = 0;
      const counted = {
        async acquire(options) {
          const own = await lock.acquire(options);
          most = Math.max(most, ++held);
          return { isHeld: () => own.isHeld(), async release() {held--; await own.release();} };
        },
      };
      const storage = await create({ lock: counted });
      await Promise.all([1, 2, 3].map(async (n) => (await openTable(storage, { lock: counted })).append([row(`l${n}`, n)])));
      assert.deepEqual([most, held], [1, 0]);
      assert.equal(await text(await openTable(storage)), 'a1 b1 c1 l11 l22 l33');
      assert.ok(!storage.keys().some((key) => key.includes('.locks')));
    });
  });
}
