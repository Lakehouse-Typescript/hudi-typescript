import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createTable, MemoryStorage, openTable, s } from '../dist/index.js';
import { keyGenerator, keyText, recordKeys } from '../dist/key-generator.js';
import { TableConfig } from '../dist/table-config.js';

const refused = { code: 'INVALID_ARGUMENT', message: /ambiguous composite record key/u };
const keys = ['tenant', 'id'];
const schema = s.struct({ tenant: s.string().nullable(), id: s.string(), seq: s.long() });
const left = { tenant: 'east,id:42', id: '7', seq: 9007199254740992n };
const right = { tenant: 'east', id: '42,id:7', seq: 9007199254740993n };

for (const type of ['copy-on-write', 'merge-on-read']) {
  test(type + ' refuses either spelling of a colliding key before it can replace or delete a row', async () => {
    const storage = new MemoryStorage();
    const base = await createTable(storage, schema, { type, recordKey: keys, orderingFields: 'seq' });
    const kept = { tenant: 'east', id: '7', seq: 9007199254740991n };
    const table = await base.upsert([kept]);
    for (const rows of [[left, right], [right, left], [left], [right]]) {
      await assert.rejects(table.upsert(rows), refused);
    }
    for (const key of [left, right, { ...kept, tenant: '__null__' }, { ...kept, id: '__empty__' }]) {
      await assert.rejects(table.append([kept, key]), refused);
      await assert.rejects(table.get(key), refused);
      await assert.rejects(table.delete({ keys: [kept, key] }), refused);
    }
    const reopened = await openTable(storage);
    assert.equal(reopened.instant, table.instant);
    assert.deepEqual(await reopened.read(), [kept]);
    assert.deepEqual(await reopened.read({ where: { op: 'and', predicates: [
      { column: 'tenant', op: 'eq', value: left.tenant }, { column: 'id', op: 'eq', value: left.id },
    ] } }), []);
  });

  test(type + ' keeps punctuation, empty and null parts distinct across commits', async () => {
    const storage = new MemoryStorage();
    const base = await createTable(storage, schema, { type, recordKey: keys, orderingFields: 'seq' });
    const rows = [null, '', 'east:1,west', '東京,region:1', ',id:x'].map((tenant, i) => ({ tenant, id: '7,id:', seq: BigInt(i) }));
    const first = await base.upsert(rows);
    const changed = { ...rows[2], seq: right.seq };
    await first.upsert([changed]);
    const latest = await openTable(storage);
    assert.deepEqual(await latest.getAll(rows), rows.map((row, i) => i === 2 ? changed : row));
    const fewer = await latest.delete({ keys: [rows[1]] });
    assert.equal(await fewer.get(rows[1]), undefined);
    assert.deepEqual(await fewer.get(rows[0]), rows[0]);
  });
}

function generate(columns, readable = false) {
  const names = Object.keys(columns);
  const config = new TableConfig(new Map([['hoodie.table.recordkey.fields', names.join(',')]]));
  const fields = names.map(name => ({ name, type: columns[name], nullable: true }));
  const { key } = keyGenerator(config, fields, name =>
    name === 'hoodie.datasource.write.keygenerator.consistent.logical.timestamp.enabled' ? String(readable) : config.get(name));
  return (...values) => key(values.map(value => [value]), 0);
}

test('typed separators move only together, with canonical values in range', () => {
  const two = generate({ a: 'string', b: 'int' });
  assert.equal(two('a,b:c', 5), 'a:a,b:c,b:5');
  const three = generate({ a: 'string', b: 'long', c: 'string' });
  assert.throws(() => three('x,b:9007199254740993,c:y', 5n, 'z'), refused);
  assert.throws(() => three('x', 9007199254740993n, 'y,b:5,c:z'), refused);
  for (const text of ['bad', '05', '9223372036854775808', '-9223372036854775809', '1.5']) {
    assert.equal(three('x,b:' + text + ',c:y', 5n, 'z'), 'a:x,b:' + text + ',c:y,b:5,c:z');
  }
  const four = generate({ a: 'string', b: 'int', c: 'boolean', d: 'string' });
  assert.throws(() => four('x,b:42,c:true,d:y', 5, false, 'z'), refused);
  assert.equal(four('x,b:42,c:yes,d:y', 5, false, 'z'), 'a:x,b:42,c:yes,d:y,b:5,c:false,d:z');
  assert.throws(() => four('x', 5, false, 'y,b:42,c:__null__,d:z'), refused);
});

test('typed key components use the same spelling for collision checks as for writes', () => {
  for (const [type, value, invalid, readable] of [
    ['date', 0, '2025-02-29'],
    ['float', 1.25, '01.25'],
    ['double', -0, '0'],
    ['uuid', 'a2acdd4e-4da6-43d2-8653-bf24482e5c1f', '1234'],
    ['binary', new Uint8Array([1, 255]), '1ff'],
    [{ type: 'fixed', size: 2 }, new Uint8Array([1, 255]), 'ff'],
    [{ type: 'enum', symbols: ['a', 'b'] }, 'a', 'c'],
    [{ type: 'decimal', precision: 5, scale: 2 }, 1289n, '1000.00'],
    [{ type: 'decimal', precision: 9, scale: 8 }, 1n, '0.00000001'],
    ['time_millis', 86399999, '86400000'],
    ['time_micros', 86399999999n, '86400000000'],
    ['timestamp', -1234567n, '-01234567'],
    ['timestamp', 12345000n, '2025-01-01 00:00:00.000', true],
    ['timestamp_millis', 0n, '2025-02-29 00:00:00.0', true],
  ]) {
    const key = generate({ a: 'string', b: type, c: 'string' }, readable);
    const wire = keyText(type, 'b', readable)(value);
    assert.throws(() => key('x,b:' + wire + ',c:y', value, 'z'), refused, wire);
    assert.throws(() => key('x', value, 'y,b:' + wire + ',c:z'), refused, wire);
    assert.equal(key('x,b:' + invalid + ',c:y', value, 'z'), 'a:x,b:' + invalid + ',c:y,b:' + wire + ',c:z');
  }
});

test('single strings and existing physical keys retain their Hudi encoding', () => {
  const single = generate({ id: 'string' });
  for (const value of ['__null__', '__empty__', 'a,id:b']) {assert.equal(single(value), value);}
  const config = new TableConfig(new Map([['hoodie.table.recordkey.fields', keys.join(',')]]));
  const stored = recordKeys(config, schema.fields);
  for (const row of [left, right]) {
    assert.equal(stored([[row.tenant], [row.id]], 0), 'tenant:east,id:42,id:7');
  }
});
