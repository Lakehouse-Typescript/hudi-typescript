import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createTable, MemoryStorage, openTable, s } from '../dist/index.js';
import { decodeDeletes, readLogBlocks } from '../dist/log-format.js';
import { bytesSource } from '../dist/parquet-read.js';

for (const timestamp of ['timestampMillis', 'timestampNtzMillis', 'timestamp', 'timestampNtz']) {
  for (const composite of [false, true]) {
    test(`ordered deletes keep exact values for ${timestamp} with ${composite ? 'several fields' : 'one field'}`, async () => {
      const storage = new MemoryStorage();
      const schema = s.struct({ id: s.string(), at: s[timestamp](), rank: s.integer() });
      const empty = await createTable(storage, schema, {
        type: 'merge-on-read', recordKey: 'id', orderingFields: composite ? ['at', 'rank'] : 'at', recordIndex: true,
      });
      const row = (id, at, rank = 1) => ({ id, at, rank });
      const rows = [row('later', 2000000n), row('earlier', -2000000n), row('equal', 1000000n), row('tie', 3000000n)];
      const base = await empty.upsert(rows);
      const [{ completionTime: since }] = await base.history();
      const deleted = await base.upsert([
        row('later', 3000000n), row('earlier', -3000000n), row('equal', 1000000n), row('tie', 3000000n, 0),
      ], { deleteWhen: () => true });
      const kept = composite ? [rows[1], rows[3]] : [rows[1]];
      const keys = rows.map(({ id }) => id);
      assert.deepEqual(await deleted.read(), kept);
      assert.deepEqual(await deleted.read({ mode: 'read-optimized' }), timestamp.endsWith('Millis') ? kept : rows);
      const changes = await Array.fromAsync(deleted.changes({ since }), ({ op, before }) => [op, before.id]);
      assert.deepEqual(changes, rows.filter((row) => !kept.includes(row)).map(({ id }) => ['delete', id]));
      for (const table of [await openTable(storage), await deleted.compact()]) {
        assert.deepEqual(await table.getAll(keys), kept);
        assert.deepEqual(await table.read(), kept);
        assert.deepEqual(await (await table.asOf(base.instant)).read(), rows);
      }
    });
  }
}

test('delete orderings keep decimal digits below the precision of a delete block', async () => {
  const schema = s.struct({ id: s.string(), price: s.decimal(20, 17) });
  const empty = await createTable(new MemoryStorage(), schema, { type: 'merge-on-read', recordKey: 'id', orderingFields: 'price' });
  const row = (id, price) => ({ id, price });
  const rows = [row('later', '0.00000000000000019'), row('earlier', '0.00000000000000082')];
  const base = await empty.upsert(rows);
  const next = await base.upsert([
    row('later', '0.00000000000000020'), row('earlier', '0.00000000000000081'),
  ], { deleteWhen: () => true });
  assert.deepEqual(await next.read(), [rows[1]]);
  const last = await next.upsert([row('earlier', '0.00000000000000100')], { deleteWhen: () => true });
  assert.deepEqual(await last.read(), []);
  assert.deepEqual(await last.read({ mode: 'read-optimized' }), [rows[1]]);
  assert.deepEqual(await (await last.compact()).read(), []);
});

test('a millisecond timestamp rounded below the minimum signed microsecond remains an older delete', async () => {
  const schema = s.struct({ id: s.string(), at: s.timestampMillis() });
  const empty = await createTable(new MemoryStorage(), schema, { type: 'merge-on-read', recordKey: 'id', orderingFields: 'at' });
  const rows = [{ id: 'a', at: 1000n }];
  const base = await empty.upsert(rows);
  const next = await base.upsert([{ id: 'a', at: -(2n ** 63n) }], { deleteWhen: () => true });
  assert.deepEqual(await next.read(), rows);
});

test('wide decimal orderings stay within the Hudi decimal(30,15) delete representation', async () => {
  const schema = s.struct({ id: s.string(), price: s.decimal(38, 2) });
  const empty = await createTable(new MemoryStorage(), schema, { type: 'merge-on-read', recordKey: 'id', orderingFields: 'price' });
  const row = (id, price) => ({ id, price: price + '.00' });
  const wide = 10n ** 33n;
  const rows = [row('a', wide), row('b', -wide), row('c', 10n ** 15n - 1n)];
  const base = await empty.append(rows);
  const next = await base.upsert([row('a', wide - 1n), row('b', -wide + 1n)], { deleteWhen: () => true });
  assert.deepEqual(await next.read({ mode: 'read-optimized' }), [rows[0], rows[2]]);
  const last = await next.upsert([rows[2]], { deleteWhen: () => true });
  assert.deepEqual(await last.read(), [rows[0]]);
  assert.deepEqual(await last.read({ mode: 'read-optimized' }), [rows[0], rows[2]]);
});

test('timestamp deletes use the numeric microsecond ordering expected by Spark', async () => {
  const storage = new MemoryStorage();
  const table = await createTable(storage, s.struct({ id: s.string(), at: s.timestamp() }), {
    type: 'merge-on-read', recordKey: 'id', orderingFields: 'at',
  });
  const base = await table.append([{ id: 'a', at: 1n }]);
  const at = 9007199254740993n;
  await base.upsert([{ id: 'a', at }], { deleteWhen: () => true });
  const log = storage.keys().find((path) => !path.startsWith('.hoodie/') && path.includes('.log.'));
  const [block] = await Array.fromAsync(readLogBlocks(bytesSource(await storage.read(log))));
  const [entry] = decodeDeletes(await block.content());
  assert.deepEqual(entry.ordering, { type: 'long', value: at });
});
