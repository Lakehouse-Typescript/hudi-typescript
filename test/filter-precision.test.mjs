import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createTable, MemoryStorage, s } from '../dist/index.js';
import { Condition } from '../dist/predicate.js';

const ids = async (table, where) => (await table.read({ columns: ['id'], where })).map(({ id }) => id).sort();

test('index lookups, file ranges and reordered batches reuse the same IN values', () => {
  const { fields } = s.struct({ other: s.integer(), id: s.long(), city: s.string() });
  const big = 9007199254740993n;
  const values = [big, '1.0001', big, null, '2.0'];
  const condition = Condition.parse({ op: 'and', predicates: [
    { column: 'id', op: 'in', values }, { column: 'city', function: 'lower', op: 'eq', value: 'hanoi' },
  ] }, fields);
  values.length = 0;
  assert.deepEqual(condition.listed('id'), [big, 2n]);
  assert.equal(condition.listed('city'), undefined);
  const range = id => condition.match(column => column === 'id' ? { min: id, max: id, values: true, nulls: false } : undefined);
  assert.equal(range(1n), 'none');
  assert.equal(range(big), 'some');
  const byCity = condition.tester([fields[2], fields[1]]);
  const byId = condition.tester([fields[1], fields[2]]);
  const cities = ['Hanoi', 'Hanoi', 'Berlin'];
  const keys = [big, 1n, 2n];
  for (const matches of [byCity([cities, keys]), byId([keys, cities])]) {
    assert.deepEqual(keys.map((_, row) => matches(row)), [true, false, false]);
  }
});

for (const type of ['copy-on-write', 'merge-on-read']) {
  test(`${type} treats missing entries in IN lists like explicit undefined values`, async () => {
    const schema = s.struct({ id: s.string(), n: s.integer().nullable() });
    const table = await (await createTable(new MemoryStorage(), schema, { type, recordKey: 'id' }))
      .append([{ id: 'a', n: 1 }, { id: 'b', n: 2 }, { id: 'c', n: null }]);
    const values = [1];
    values.length = 2;
    const where = { column: 'n', op: 'not-in', values };
    assert.deepEqual(await ids(table, { ...where, op: 'in' }), ['a']);
    assert.deepEqual(await ids(table, { ...where, values: [1, undefined] }), []);
    assert.deepEqual(await ids(table, where), []);
    const updated = await table.update({ where, values: { n: 99 } });
    const kept = await updated.delete({ where });
    assert.deepEqual(await kept.read(), await table.read());
  });

  test(`${type} matches binary and fixed IN lists by their bytes across projections`, async () => {
    const schema = s.struct({ id: s.string(), info: s.struct({ code: s.binary() }).nullable(), pair: s.fixed(2) });
    const empty = await createTable(new MemoryStorage(), schema, { type, recordKey: 'id' });
    const bytes = (...values) => Uint8Array.of(...values);
    const first = await empty.append([
      { id: 'a', info: { code: bytes() }, pair: bytes(0, 0) },
      { id: 'b', info: { code: bytes(1) }, pair: bytes(0, 255) },
      { id: 'c', info: { code: bytes(1, 0) }, pair: bytes(1, 0) },
      { id: 'd', info: { code: bytes(255) }, pair: bytes(255, 255) },
      { id: 'e', info: null, pair: bytes(255, 0) },
    ]);
    const table = await first.upsert([{ id: 'c', info: { code: bytes(1, 1) }, pair: bytes(1, 1) }]);
    const code = { column: 'info.code', op: 'in', values: [bytes(1, 1), bytes(), bytes(1, 1), bytes(1, 0)] };
    const pair = { column: 'pair', op: 'in', values: [bytes(255, 255), bytes(1, 1), bytes(0, 255)] };
    assert.deepEqual(await ids(table, code), ['a', 'c']);
    assert.deepEqual(await ids(table, { ...code, op: 'not-in' }), ['b', 'd']);
    assert.deepEqual(await ids(table, { ...code, op: 'not-in', values: [...code.values, null] }), []);
    assert.deepEqual(await ids(table, { ...code, values: [] }), []);
    assert.deepEqual(await ids(table, pair), ['b', 'c', 'd']);
    const where = { op: 'and', predicates: [pair, { op: 'not', predicate: code }] };
    const batch = await table.readColumnar({ columns: ['pair', 'id'], where });
    assert.deepEqual(Array.from(batch.columns.id).sort(), ['b', 'd']);
    assert.deepEqual(await ids(await table.delete({ where })), ['a', 'c', 'e']);
  });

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
