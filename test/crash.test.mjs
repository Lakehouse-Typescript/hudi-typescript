import assert from 'node:assert/strict';
import { describe, test } from 'node:test';
import { MemoryStorage } from '../dist/memory-storage.js';
import { processTag } from '../dist/process-tag.js';
import { s } from '../dist/schema-builder.js';
import { createTable, openTable } from '../dist/table.js';

const schema = s.struct({ id: s.string(), city: s.string(), n: s.integer(), ts: s.long() });
const row = (id, n, ts) => ({ id, city: ['x', 'y'][Number(id) % 2], n, ts: BigInt(ts) });
const late = row('30', 1, 9);
const gone = `999999999@${processTag().split('@')[1]}`;
let copies = 0;

/** The files at an address of the same length, so that no writer of this process has its lock. Its last writer is a process that has ended. */
async function copy(storage) {
  const location = `memory:/t${String(++copies).padStart(6, '0')}`;
  return new MemoryStorage(location, await Promise.all(storage.keys().map(async (key) => {
    const contents = Buffer.from(await storage.read(key)).toString('latin1').replaceAll(storage.location, location).replaceAll(processTag(), gone);
    return [key, Buffer.from(contents, 'latin1')];
  })));
}

/** Stops answering before a change, like a process that is killed there. */
function mortal(storage, changes) {
  let left = changes;
  let die;
  const death = new Promise((resolve) => {die = () => resolve('dead');});
  const wrap = (name, isChange) => (...args) => {
    if (isChange) {left--;}
    if (left >= 0) {return storage[name](...args);}
    die();
    return new Promise(() => {});
  };
  const reads = ['list', 'read', 'stat', 'readVersioned'].map((name) => [name, wrap(name, false)]);
  const writes = ['create', 'replace', 'remove', 'removeDirectory', 'replaceVersion'].map((name) => [name, wrap(name, true)]);
  return { storage: { location: storage.location, ...Object.fromEntries([...reads, ...writes]) }, death };
}

const rowsOf = async (storage) => (await (await openTable(storage)).read({ columns: ['id', 'n'] })).map(({ id, n }) => `${id}=${n}`).sort().join(' ');

const operations = {
  append: (table) => table.append([row('20', 1, 5), row('21', 2, 5)]),
  upsert: (table) => table.upsert([row('1', 70, 5), row('2', 71, 5), row('20', 72, 5)]),
  delete: (table) => table.delete({ keys: ['1', '2'] }),
  overwrite: (table) => table.overwrite([row('20', 1, 5)]),
  cluster: (table) => table.cluster({ by: 'n' }),
  restore: async (table) => table.restore((await table.savepoints())[0].instant),
};

for (const type of ['copy-on-write', 'merge-on-read']) {
  describe(`a writer that is killed leaves a ${type} table whole`, { concurrency: true }, () => {
    const start = (async () => {
      const storage = new MemoryStorage();
      const settings = { 'hoodie.metadata.compact.max.delta.commits': 3, 'hoodie.clean.commits.retained': 1 };
      const empty = await createTable(storage, schema, { name: 'trips', type, recordKey: 'id', partitionBy: 'city', orderingFields: 'ts', recordIndex: true, ...settings });
      const filled = await empty.append(Array.from({ length: 8 }, (_, n) => row(String(n), n, 1)));
      await (await (await filled.upsert([row('3', 30, 2)])).savepoint()).upsert([row('4', 40, 3)]);
      return storage;
    })();
    const all = type === 'merge-on-read' ? { ...operations, compact: (table) => table.compact() } : operations;
    for (const [name, run] of Object.entries(all)) {
      test(`during ${name}`, async () => {
        const base = await start;
        const before = await rowsOf(base);
        const whole = await copy(base);
        await run(await openTable(whole));
        const after = await rowsOf(whole);
        for (let changes = 0; ; changes++) {
          const storage = await copy(base);
          const { storage: own, death } = mortal(storage, changes);
          if (await Promise.race([death, openTable(own).then(run)]) !== 'dead') {
            assert.ok(changes > 5);
            break;
          }
          let left = await copy(storage);
          const seen = await rowsOf(left);
          assert.ok(seen === before || seen === after, `change ${changes}: ${seen}`);
          if (name === 'cluster' || name === 'upsert') {
            // The next writer is killed as well, while it cleans up.
            const next = mortal(left, changes * 5 % 17);
            await Promise.race([next.death, openTable(next.storage).then((table) => table.append([]))]);
            left = await copy(left);
            assert.equal(await rowsOf(left), seen, `change ${changes} and ${changes * 5 % 17}`);
          }
          // Later writers clean up and go on. A restore has to be finished first.
          let expected = seen;
          await (await openTable(left)).upsert([late]).catch(async (error) => {
            assert.match(error.message, /did not finish/u);
            await run(await openTable(left));
            await (await openTable(left)).upsert([late]);
            expected = after;
          });
          assert.equal(await rowsOf(left), [...expected.split(' '), '30=1'].sort().join(' '), `change ${changes}`);
          const pending = left.keys().filter((key) => /^\.hoodie\/timeline\/\d+\.(?:commit|deltacommit|inflight|replacecommit|clustering|rollback)\b/u.test(key))
            .map((key) => key.slice(17, 34)).filter((time) => !left.keys().some((key) => key.startsWith(`.hoodie/timeline/${time}_`)));
          assert.deepEqual(pending, [], `change ${changes}`);
        }
      });
    }
  });
}

test('a failed write leaves none of its files, also when some of them arrive late', async () => {
  const storage = new MemoryStorage();
  const created = await createTable(storage, s.struct({ id: s.string(), part: s.string(), n: s.integer() }), { recordKey: 'id', partitionBy: 'part' });
  const rows = (n) => Array.from({ length: 12 }, (_, index) => ({ id: String(index), part: `p${index}`, n }));
  const table = await created.append(rows(1));
  const filesNow = async () => (await Promise.all(rows(1).map(async ({ part }) => storage.list(part)))).flat().map(({ name }) => name).sort();
  const before = await filesNow();
  const replace = storage.replace.bind(storage);
  let files = 0;
  storage.replace = async (path, ...rest) => {
    if (!path.endsWith('.parquet') || path.startsWith('.hoodie')) {return replace(path, ...rest);}
    if (files++ === 0) {throw new Error('The disk is full');}
    await new Promise((wake) => {setTimeout(wake, 20);});
    return replace(path, ...rest);
  };
  await assert.rejects(table.upsert(rows(2)), /The disk is full/);
  await new Promise((wake) => {setTimeout(wake, 100);});
  assert.ok(files > 1 && files < 12, `${files} files`);
  assert.deepEqual(await filesNow(), before);
  storage.replace = replace;
  assert.deepEqual((await (await table.upsert(rows(3).slice(0, 1))).read()).map(({ n }) => n).sort(), [...Array(11).fill(1), 3]);
});
