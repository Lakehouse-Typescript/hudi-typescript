import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createTable, MemoryStorage, openTable, s } from '../dist/index.js';

const invalid = { code: 'INVALID_ARGUMENT' };
const schema = s.struct({
  city: s.string(), trip: s.long(), station: s.string(),
  tags: s.map(s.string()), samples: s.array(s.string()),
});
const row = {
  city: 'München🛞', trip: 9007199254740993n, station: '\uFEFF東京',
  tags: new Map([['\uFFFD', 'central'], ['🚲', 'east']]), samples: ['e\u0301', 'é', 'x\0y'],
};

for (const type of ['copy-on-write', 'merge-on-read']) {
  test(type + ' keeps distinct Unicode keys and rejects incomplete pairs before a commit', async () => {
    const storage = new MemoryStorage();
    const table = await createTable(storage, schema, { type, recordKey: ['city', 'trip'], partitionBy: 'city' });
    const replacement = { ...row, city: '\uFFFD' };
    const first = await table.upsert([row, replacement]);
    for (const city of ['\ud800', '\udc00', 'x\udfffy', '🛞\ud800']) {
      const bad = { ...row, city };
      await assert.rejects(first.upsert([bad]), invalid);
      await assert.rejects(first.getAll([row, bad]), invalid);
      await assert.rejects(first.delete({ keys: [bad] }), invalid);
    }
    for (const patch of [
      { station: 'a\udfffb' }, { samples: ['\ud800'] }, { tags: new Map([['\udfff', 'north']]) },
      { tags: { '\ud800': 'west' } }, { tags: { east: '\udfff' } },
    ]) {
      await assert.rejects(first.upsert([{ ...row, ...patch }]), invalid);
    }
    const reopened = await openTable(storage);
    assert.equal(reopened.instant, first.instant);
    assert.deepEqual(await reopened.getAll([replacement, row]), [replacement, row]);
  });
}
