import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createTable, MemoryStorage, s } from '../dist/index.js';
import { Condition } from '../dist/predicate.js';

const ids = async (table, where) => (await table.read({ columns: ['id'], where })).map(({ id }) => id).sort();

for (const type of ['copy-on-write', 'merge-on-read']) {
  test(`${type} filters keep microseconds when the column stores milliseconds`, async () => {
    const schema = s.struct({ id: s.string(), at: s.timestampMillis().nullable(), local: s.timestampNtzMillis().nullable() });
    const empty = await createTable(new MemoryStorage(), schema, { type, recordKey: 'id', recordIndex: true, uniqueKeys: true });
    const table = await (await empty.append([
      { id: 'a', at: -1000n, local: -1000n }, { id: 'b', at: 0n, local: 0n }, { id: 'c', at: 1000n, local: 1000n }, { id: 'd' },
    ])).createIndex({ type: 'secondary', column: 'at' });

    const after = "timestamp '1970-01-01 00:00:00.000001'";
    const before = "timestamp '1969-12-31 23:59:59.999999'";
    assert.deepEqual(await ids(table, `at = ${after}`), []);
    assert.deepEqual(await ids(table, `at <> ${after}`), ['a', 'b', 'c']);
    assert.deepEqual(await ids(table, `at < ${after}`), ['a', 'b']);
    assert.deepEqual(await ids(table, `${before} <= local`), ['b', 'c']);
    assert.deepEqual(await ids(table, `local between ${before} and ${after}`), ['b']);
    assert.deepEqual(await ids(table, { column: 'at', op: 'in', values: [-1n, 1n, 1000n] }), ['c']);
    assert.deepEqual(await ids(table, { column: 'at', op: 'not-in', values: [-1n, 1n, null] }), []);

    const kept = await table.delete({ where: `at = ${after}` });
    assert.deepEqual(await ids(kept), ['a', 'b', 'c', 'd']);
    const fewer = await kept.delete({ where: `at < ${after}` });
    assert.deepEqual(await ids(fewer), ['c', 'd']);
  });

  test(`${type} integer filters keep exact boundaries and indexed keys`, async () => {
    const schema = s.struct({ id: s.long(), n: s.integer().nullable() });
    const empty = await createTable(new MemoryStorage(), schema, { type, recordKey: 'id', recordIndex: true, uniqueKeys: true });
    const big = 9007199254740993n;
    const table = await empty.append([{ id: 0n, n: -1 }, { id: 1n, n: 1 }, { id: big }]);
    assert.deepEqual(await ids(table, 'id = 1.00000000000000001'), []);
    assert.deepEqual(await ids(table, 'id < 1.00000000000000001'), [0n, 1n]);
    assert.deepEqual(await ids(table, 'id = 1e-400'), []);
    assert.deepEqual(await ids(table, "id = '9007199254740993'"), [big]);
    assert.deepEqual(await ids(table, 'id in (1.00000000000000001, 9007199254740993.0)'), [big]);
    assert.deepEqual(await ids(table, 'id > 9007199254740992.999999'), [big]);
    assert.deepEqual(await ids(table, 'n >= -0.99999999999999999'), [1n]);
    assert.deepEqual(await ids(table, 'n < 2147483648 and n > -2147483649'), [0n, 1n]);
    assert.deepEqual(await ids(table, 'n in (-1, 2147483648, 0.99999999999999999)'), [0n]);
    assert.deepEqual(await ids(table, 'n not in (1.1, null)'), []);
    assert.deepEqual(await ids(table, 'id > 9223372036854775807.1'), []);
    const changed = await table.update({ where: 'id in (1.00000000000000001, 9007199254740993)', values: { n: 2 } });
    assert.deepEqual(await ids(changed, 'n = 2'), [big]);
    await assert.rejects(table.read({ where: { column: 'id', op: 'eq', value: Number(big) } }), { code: 'INVALID_ARGUMENT' });
  });
}

test('millisecond time filters agree on row tests, statistics and index values', () => {
  const fields = [{ name: 'clock', type: 'time_millis', nullable: false }];
  const condition = Condition.parse("clock < '00:00:00.001001'", fields);
  assert.equal(condition.tester(fields)([[1]])(0), true);
  assert.equal(condition.match(() => ({ min: 1, max: 1, values: true, nulls: false })), 'all');
  assert.deepEqual(Condition.parse("clock in ('00:00:00.001001', '00:00:00.002')", fields).listed('clock'), [2]);
});

test('decimal filters distinguish extra zeros from a value between cents', async () => {
  const schema = s.struct({ id: s.string(), price: s.decimal(10, 2).nullable() });
  const table = await (await createTable(new MemoryStorage(), schema, { recordKey: 'id' })).append([
    { id: 'a', price: '-1.01' }, { id: 'b', price: '-1.00' }, { id: 'c', price: '0.00' }, { id: 'd' },
  ]);
  assert.deepEqual(await ids(table, 'price in (-1.001, -1.000, 1e-400)'), ['b']);
  assert.deepEqual(await ids(table, 'price not in (-1.001, -1.000, 1e-400)'), ['a', 'c']);
  assert.deepEqual(await ids(table, 'price < -1.001'), ['a']);
  assert.deepEqual(await ids(table, 'price >= -1.001'), ['b', 'c']);
});
