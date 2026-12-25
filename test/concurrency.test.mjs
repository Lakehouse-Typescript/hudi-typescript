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

describe('files that cleaning takes away', () => {
  const settings = { recordKey: 'id', 'hoodie.clean.commits.retained': 1 };
  const schema = s.struct({ id: s.string(), n: s.integer() });
  /** Commits often enough that all files of the state before are gone. */
  const moveOn = async (table) => {for (let n = 0; n < 4; n++) {table = await table.upsert([{ id: 'b', n }]);} return table;};
  /** Runs something once, before the next read of a data file. */
  const beforeRead = (storage, run) => {
    const read = storage.read.bind(storage);
    let isDone = false;
    storage.read = async (path, ...rest) => {
      if (!isDone && path.endsWith('.parquet') && !path.startsWith('.hoodie')) {isDone = true; await run();}
      return read(path, ...rest);
    };
  };

  test('a table object says that its rows are gone', async () => {
    const old = await (await createTable(new MemoryStorage(), schema, settings)).append([{ id: 'a', n: 1 }]);
    const table = await moveOn(old);
    for (const look of [() => old.read(), () => old.readColumnar(), () => old.get('a'), () => old.getAll(['a']), async () => {for await (const _ of old.scan()) {/* Never gets here. */}}]) {
      await assert.rejects(look(), { code: 'SNAPSHOT_UNAVAILABLE', message: /latest\(\)/ });
    }
    assert.equal((await old.latest()).instant, table.instant);
    assert.equal((await (await old.latest()).read()).length, 2);
  });

  test('a lost file of the newest state is no conflict', async () => {
    const storage = new MemoryStorage();
    const table = await (await createTable(storage, schema, settings)).append([{ id: 'a', n: 1 }]);
    const file = (await storage.list('')).find(({ name }) => name.endsWith('.parquet'));
    await storage.remove(file.name);
    await assert.rejects(table.read(), { code: 'FILE_NOT_FOUND' });
    await assert.rejects(table.upsert([{ id: 'a', n: 2 }]), { code: 'FILE_NOT_FOUND' });
  });

  test('a write runs again on the new state', async () => {
    const storage = new MemoryStorage();
    const lock = new InProcessLockProvider();
    // Keeping files by their number of versions takes no heed of writes that are under way.
    const versions = { 'hoodie.clean.policy': 'KEEP_LATEST_FILE_VERSIONS', 'hoodie.clean.fileversions.retained': 1 };
    const table = await (await createTable(storage, schema, { ...settings, ...versions, lock })).append([{ id: 'a', n: 1 }]);
    beforeRead(storage, () => moveOn(table));
    assert.deepEqual((await (await table.upsert([{ id: 'a', n: 9 }])).read()).sort((x, y) => x.id < y.id ? -1 : 1), [{ id: 'a', n: 9 }, { id: 'b', n: 3 }]);
  });

  for (const type of ['record', 'bloom', 'column-stats']) {
    test(`an index of the type ${type} is built from the files that are left`, async () => {
      const storage = new MemoryStorage();
      const lock = new InProcessLockProvider();
      const table = await (await createTable(storage, schema, { ...settings, lock, 'hoodie.metadata.index.column.stats.enable': 'false' })).append([{ id: 'a', n: 1 }]);
      beforeRead(storage, () => moveOn(table));
      const indexed = await table.createIndex({ type });
      assert.deepEqual((await indexed.indexes()).map((index) => index.type), [type]);
      assert.deepEqual(await indexed.read({ where: 'n = 3' }), [{ id: 'b', n: 3 }]);
      assert.deepEqual(await indexed.get('a'), { id: 'a', n: 1 });
    });
  }
});
