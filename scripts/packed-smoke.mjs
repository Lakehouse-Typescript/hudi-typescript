// Runs in a folder where the packed package is installed.
import assert from 'node:assert/strict';
import { MemoryStorage, createTable, s } from 'hudi-typescript';
import { openTable } from 'hudi-typescript/browser';

const schema = s.struct({ id: s.string(), n: s.integer() });
const rows = [{ id: 'a', n: 1 }, { id: 'b', n: 2 }];
for (const location of ['trips', new MemoryStorage()]) {
  const table = await (await createTable(location, schema, { recordKey: 'id' })).append(rows);
  assert.deepEqual(await (await table.upsert([{ id: 'b', n: 3 }])).read({ where: 'n > 1' }), [{ id: 'b', n: 3 }]);
  if (location instanceof MemoryStorage) {assert.equal((await (await openTable(location)).read()).length, 2);}
}
