import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createTable, MemoryStorage, s } from '../dist/index.js';

const schema = s.struct({ id: s.string(), city: s.string(), fare: s.double() });

test('base file planning follows the pinned timeline across replacements and deletes', async () => {
  const storage = new MemoryStorage();
  const table = await createTable(storage, schema, { type: 'copy-on-write', recordKey: 'id', partitionBy: 'city' });
  assert.deepEqual(await table.planBaseFiles(), []);
  const first = await table.upsert([{ id: 'a', city: 'Paris', fare: 1 }, { id: 'b', city: 'Rome', fare: 2 }]);
  const files = await first.planBaseFiles();
  assert.deepEqual(files.map((file) => file.partition), ['Paris', 'Rome']);
  for (const file of files) {
    assert.equal(file.instant, first.instant);
    assert.equal(file.size, (await storage.stat(file.path)).size);
  }
  const second = await first.upsert([{ id: 'a', city: 'Paris', fare: 3 }]);
  const next = await second.planBaseFiles();
  assert.notEqual(next[0].path, files[0].path);
  assert.deepEqual(next[1], files[1]);
  assert.deepEqual(await first.planBaseFiles(), files);
  const last = await second.deletePartitions(['Rome']);
  assert.deepEqual(await last.planBaseFiles(), [next[0]]);
  await assert.rejects(last.planBaseFiles({ signal: AbortSignal.abort() }), { name: 'AbortError' });
});

test('base file planning requires Copy-on-Write', async () => {
  const table = await createTable(new MemoryStorage(), schema, { type: 'merge-on-read', recordKey: 'id' });
  await assert.rejects(table.planBaseFiles(), { code: 'UNSUPPORTED_FEATURE' });
});
