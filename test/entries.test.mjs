import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { describe, test } from 'node:test';
import * as browser from '../dist/browser.js';
import { R2BindingStorage } from '../dist/r2.js';
import { main } from '../dist/cli.js';
import { createTable, HudiError, MemoryStorage, openTable, s } from '../dist/index.js';

const schema = s.struct({ id: s.string(), n: s.long(), bytes: s.binary().nullable() });

test('Workers use the native R2 binding through the browser entry', () => {
  assert.equal(browser.R2BindingStorage, R2BindingStorage);
});

test('the browser entry loads no module of Node.js', () => {
  const seen = new Set();
  const visit = (file) => {
    if (seen.has(file.href)) {return;}
    seen.add(file.href);
    for (const [, name] of readFileSync(file, 'utf8').matchAll(/^(?:import|export)\b[^'"]*?from ['"]([^'"]+)['"]|^import ['"]([^'"]+)['"]/gmu)) {
      assert.ok(!name?.startsWith('node:') && !name?.startsWith('@aws-sdk/'), `${file.pathname} loads ${name}`);
      if (name?.startsWith('.')) {visit(new URL(name, file));}
    }
  };
  visit(new URL('../dist/browser.js', import.meta.url));
  assert.ok(seen.size > 30);
});

test('the browser entry reads tables that the other one writes', async () => {
  const storage = new MemoryStorage();
  const first = await (await createTable(storage, schema, { type: 'merge-on-read', recordKey: 'id' })).append([{ id: 'a', n: 1 }, { id: 'b', n: 2 }]);
  await first.upsert([{ id: 'a', n: 3 }]);
  const table = await browser.openTable(new browser.MemoryStorage(storage.location, await Promise.all(storage.keys().map(async (key) => [key, await storage.read(key)]))));
  assert.deepEqual((await table.read({ columns: ['id', 'n'] })).sort((left, right) => left.id < right.id ? -1 : 1), [{ id: 'a', n: 3n }, { id: 'b', n: 2n }]);
  assert.equal((await (await table.asOf(first.instant)).get('a')).n, 1n);
  assert.equal(table.upsert, undefined);
});

describe('the command line', () => {
  const run = async (...args) => {
    let text = '';
    await main(args, (part) => {text += part;});
    return text;
  };

  test('shows and reads tables', async () => {
    const folder = await mkdtemp(join(tmpdir(), 'hudi-'));
    try {
      const path = join(folder, 'trips');
      const first = await (await createTable(path, schema, { recordKey: 'id' })).append([{ id: 'a', n: 1, bytes: new Uint8Array([1, 2]) }, { id: 'b', n: 2 }]);
      await first.upsert([{ id: 'b', n: 5 }]);
      const shown = JSON.parse(await run('inspect', path));
      assert.deepEqual([shown.name, shown.type, shown.recordKey, shown.history.length], ['trips', 'copy-on-write', ['id'], 2]);
      const lines = async (...args) => (await run('read', path, ...args)).trim().split('\n').map((line) => JSON.parse(line));
      assert.deepEqual(await lines(), [{ id: 'a', n: 1, bytes: 'AQI=' }, { id: 'b', n: 5, bytes: null }]);
      assert.deepEqual(await lines('--columns', 'n', '--where', 'n > 1'), [{ n: 5 }]);
      assert.deepEqual(await lines('--columns', 'n', '--as-of', first.instant, '--limit', '1'), [{ n: 1 }]);
      assert.deepEqual(await lines('--columns', 'id', '--since', (await first.history())[0].completionTime), [{ id: 'b' }]);
    } finally {await rm(folder, { recursive: true });}
  });

  test('explains itself', async () => {
    assert.match(await run('--help'), /^Usage:/u);
    for (const args of [[], ['read'], ['write', 'x'], ['read', 'x', '--other'], ['read', 'x', 'y']]) {
      await assert.rejects(run(...args), (error) => error instanceof HudiError && /Usage:/u.test(error.message));
    }
    await assert.rejects(run('inspect', join(tmpdir(), 'no-such-table')), { code: 'TABLE_NOT_FOUND' });
  });
});

test('a table in a folder is found by its path and by its URL', async () => {
  const folder = await mkdtemp(join(tmpdir(), 'hudi-'));
  try {
    await (await createTable(`${folder}/a table`, schema, { name: 'spaced', recordKey: 'id', partitionBy: 'id' })).append([{ id: 'x/ä %', n: 1 }]);
    for (const location of [`${folder}/a table`, `${folder}/a table/`, new URL(`file://${folder}/a%20table`)]) {assert.equal((await (await openTable(location)).read()).length, 1);}
  } finally {await rm(folder, { recursive: true });}
});
