import assert from 'node:assert/strict';
import { cp, mkdtemp, readdir, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { describe, test } from 'node:test';
import { decodeInstantFile } from '../dist/commit-metadata.js';
import { MemoryStorage } from '../dist/memory-storage.js';
import { openTable } from '../dist/table.js';
import { decodeUtf8, encodeUtf8 } from '../dist/text.js';

// Spark bootstrapped this table from 12 rows in /data/cow/src, in 3 partitions with a file each.
const fixture = new URL('fixtures/bootstrapped/', import.meta.url);
const INDEX = '.hoodie/.aux/.bootstrap/.partitions/00000000-0000-0000-0000-000000000000-0_1-0-1_00000000000001.hfile';

async function load(folder) {
  const root = new URL(`${folder}/`, fixture);
  const files = (await readdir(root, { recursive: true, withFileTypes: true })).filter((entry) => entry.isFile());
  return new Map(await Promise.all(files.map(async ({ parentPath, name }) => {
    const path = join(parentPath, name);
    return [path.slice(root.pathname.length), await readFile(path)];
  })));
}

const [tableFiles, sourceFiles] = [await load('table'), await load('source')];
const source = new MemoryStorage('memory:/source', sourceFiles);

function stored(type = 'copy-on-write') {
  const files = new Map(tableFiles);
  if (type === 'merge-on-read') {
    files.set('.hoodie/hoodie.properties', encodeUtf8(decodeUtf8(files.get('.hoodie/hoodie.properties')).replace('COPY_ON_WRITE', 'MERGE_ON_READ')));
  }
  return new MemoryStorage('memory:/table', files);
}

const byTs = (rows) => rows.sort((a, b) => Number(a.ts - b.ts));
const row = (n) => ({
  id: String(n), fare: n % 7 === 0 ? null : (n * 1.5).toFixed(1), ts: BigInt(n), at: 1_704_103_200_000_000n + BigInt(n) * 86_400_000_000n,
  st: { x: n, y: String(n) }, arr: [n, 7], city: `c${n % 3}`,
});
const rows = Array.from({ length: 12 }, (_, n) => row(n));

describe('a bootstrapped table', () => {
  test('reads the columns of its source files next to its own', async () => {
    const table = await openTable(stored(), { bootstrapSource: source });
    assert.deepEqual(byTs(await table.read()), rows);
    assert.deepEqual(await table.read({ columns: ['id', 'city'], where: 'ts >= 10' }), [{ id: '10', city: 'c1' }, { id: '11', city: 'c2' }]);
    const [first] = await table.read({ columns: ['_hoodie_record_key', '_hoodie_partition_path', 'fare'], where: "id = '4'" });
    assert.deepEqual(first, { _hoodie_record_key: '4', _hoodie_partition_path: 'city=c1', fare: '6.0' });
    assert.deepEqual(await table.read({ columns: ['id'], where: "city = 'c1' and _hoodie_record_key = '7'" }), [{ id: '7' }]);
  });

  test('finds its source files by their address', async () => {
    const asked = [];
    const storage = stored();
    storage.at = (location) => {
      asked.push(location);
      return source;
    };
    assert.deepEqual(byTs(await (await openTable(storage)).read()), rows);
    assert.deepEqual(asked, ['/data/cow/src']);
  });

  test('asks for the folder of source files that have moved', async (t) => {
    const storage = stored();
    storage.at = () => new MemoryStorage();
    await assert.rejects((await openTable(storage)).read(), (error) => error.code === 'FILE_NOT_FOUND' && /\/data\/cow\/src.*bootstrapSource/u.test(error.message));
    const folder = await mkdtemp(join(tmpdir(), 'hudi-bootstrap-'));
    t.after(() => rm(folder, { recursive: true }));
    await cp(new URL('source', fixture), folder, { recursive: true });
    assert.deepEqual(byTs(await (await openTable(storage, { bootstrapSource: folder })).read()), rows);
  });

  test('says when a source file has changed', async () => {
    const changed = new MemoryStorage('memory:/source', [...sourceFiles].map(([name, contents]) => [name, contents.subarray(1)]));
    await assert.rejects((await openTable(stored(), { bootstrapSource: changed })).read(), (error) => error.code === 'CORRUPT_DATA' && /has changed/u.test(error.message));
  });

  test('reads its own columns when its index is lost', async () => {
    const storage = stored();
    await storage.remove(INDEX);
    const table = await openTable(storage, { bootstrapSource: source });
    assert.equal((await table.read({ columns: ['_hoodie_record_key', 'city'] })).length, 12);
    await assert.rejects(table.read({ columns: ['fare'] }), (error) => error.code === 'FILE_NOT_FOUND' && /lost its index/u.test(error.message));
  });

  for (const type of ['copy-on-write', 'merge-on-read']) {
    test(`takes writes as ${type}`, async () => {
      const storage = stored(type);
      const table = await openTable(storage, { bootstrapSource: source });
      const changed = { ...row(4), fare: '99.0', ts: 40n };
      const added = { ...row(20), city: 'c1' };
      const upserted = await table.upsert([changed, added]);
      const expected = [...rows.filter(({ id }) => id !== '4'), changed, added];
      assert.deepEqual(byTs(await upserted.read()), byTs([...expected]));
      const smaller = await upserted.delete({ keys: ['5', '6'] });
      const left = byTs(expected.filter(({ id }) => id !== '5' && id !== '6'));
      assert.deepEqual(byTs(await smaller.read()), left);
      // A full rewrite needs the source files no more.
      const own = type === 'merge-on-read' ? await smaller.compact() : smaller;
      await own.cluster({ by: 'ts' });
      await storage.remove(INDEX);
      assert.deepEqual(byTs(await (await openTable(storage)).read()), left);
    });
  }

  test('names the source files in the plans for other engines', async () => {
    const storage = stored('merge-on-read');
    const table = await (await openTable(storage, { bootstrapSource: source })).upsert([{ ...row(4), ts: 40n }]);
    await table.compact();
    const plan = storage.keys().find((key) => key.endsWith('.compaction.requested'));
    const { operations } = decodeInstantFile(await storage.read(plan));
    assert.deepEqual(operations.map(({ bootstrapFilePath }) => bootstrapFilePath.replace(/part-.*/u, '')), ['file:/data/cow/src/city=c1/']);
  });
});
