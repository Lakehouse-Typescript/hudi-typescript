import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { registerHooks } from 'node:module';
import { describe, test } from 'node:test';
import { HudiError } from '../dist/errors.js';
import { LanceFile } from '../dist/lance-file.js';
import { bytesSource } from '../dist/parquet-read.js';

// The Lance project's own Python writer made types-*, blobs-*, groups-* and claims-*, Hudi 1.2 on Spark 3.5 made spark-*.
const fixture = async (name) => new Uint8Array(await readFile(new URL(`fixtures/lance/${name}.lance`, import.meta.url)));
const open = async (name, location) => LanceFile.open(bytesSource(await fixture(name)), location);
const isCode = (...codes) => (error) => error instanceof HudiError && codes.includes(error.code);
const bytes = (...values) => Uint8Array.from(values);
const text = (value) => new TextEncoder().encode(value);
const floats = (...values) => new Uint8Array(Float32Array.from(values).buffer);
const doubles = (...values) => new Uint8Array(Float64Array.from(values).buffer);
const field = (name, type, rest) => ({ name, type, nullable: true, ...rest });

/** All rows of the wanted columns, or of all columns, by name. */
const readAll = async (file, wanted = file.schema.fields) => {
  const columns = Object.fromEntries(wanted.map(({ name }) => [name, []]));
  for (const group of file.groups) {
    for (const [index, vector] of (await file.readGroup(group, wanted)).entries()) {
      assert.equal(vector.length, group.rows);
      for (const value of Array.from(vector)) {columns[wanted[index].name].push(value);}
    }
  }
  return columns;
};

const flatColumns = {
  id: ['k0', 'k1', 'k2', 'k3', 'k4', 'k5'],
  li: [[1, null, 3], [], null, [null], [4], [5, 6]],
  ll: [[['a'], [], null, ['b', null]], [], null, [null], [[]], [['c']]],
  v: [floats(1, 2), null, floats(3, 4), floats(5, 6), floats(7.5, 8.5), null],
  req: Array(6).fill(doubles(1, 2)),
  allnull: Array(6).fill(null),
  const: Array(6).fill('same'),
  i8: [1, -1, null, 127, -128, 0],
  u32: [0n, 4294967295n, null, 1n, 2n, 3n],
  bin: [bytes(), bytes(0, 255), null, text('abc'), text('d'), text('e')],
  fsb: [text('abc'), null, text('def'), text('ghi'), text('jkl'), text('mno')],
  t32: [1, null, 3, 4, 5, 6],
  t64: [1n, null, 3n, 4n, 5n, 6n],
  tns: [-1n, null, 3n, 4n, 0n, 0n],
  tms: [-1n, null, 3999n, 4000n, 5n, 6n],
  ts: [-1000n, null, 3000n, 4000n, 5000n, 6000n],
  dec: [null, -150n, 9999999999999999999999999999n, 1n, 100n, -9999999999999999999999999999n],
};
const flatTypes = {
  id: 'string', v: { type: 'vector', dimension: 2, element: 'float' }, req: { type: 'vector', dimension: 2, element: 'double' },
  allnull: 'long', const: 'string', i8: 'int', u32: 'long', bin: 'binary', fsb: { type: 'fixed', size: 3 },
  t32: 'time_millis', t64: 'time_micros', tns: 'timestamp', tms: 'timestamp_ntz_millis', ts: 'timestamp_millis',
  dec: { type: 'decimal', precision: 28, scale: 2 }, li: { type: 'array', element: 'int', elementNullable: true },
};

/** The structs of the fixtures, with what stands for a null struct. */
const nestedColumns = (nullZ) => {
  const nullStruct = nullZ && { x: null, y: null, z: nullZ };
  return {
    st: [
      { x: 1, y: 'a', z: { p: 1.5, q: [1n, null] } }, nullStruct, { x: null, y: null, z: nullZ },
      { x: 2, y: '', z: { p: null, q: null } }, { x: 3, y: 'ä', z: { p: 2.5, q: [] } }, { x: 4, y: 'b', z: { p: 3.5, q: [7n, 8n, 9n] } },
    ],
    ls: [
      [{ x: 1, y: 'a', z: nullZ }, nullStruct], [], null, [{ x: null, y: null, z: { p: 1, q: [1n] } }],
      [{ x: 2, y: 'q', z: { p: null, q: [] } }], [],
    ],
  };
};
const mapColumns = {
  m: [new Map([['a', 1], ['b', null]]), new Map(), null, new Map([['c', 3]]), new Map([['d', 4]]), new Map()],
  ms: [
    new Map([['a', { x: 1, y: 'q', z: null }], ['b', null]]), new Map(), null,
    new Map([['c', { x: null, y: null, z: { p: 1, q: [1n, 2n] } }]]), new Map(), new Map(),
  ],
};

describe('types', () => {
  const expected = {
    // This version has no null structs, only structs without values.
    '2.0': { ...flatColumns, ...nestedColumns({ p: null, q: null }) },
    2.1: { ...flatColumns, ...nestedColumns(null) },
    2.2: { ...flatColumns, ...nestedColumns(null), ...mapColumns },
  };
  for (const [version, columns] of Object.entries(expected)) {
    test(`every type and every kind of null in Lance ${version}`, async () => {
      const file = await open(`types-${version}`);
      assert.equal(file.rows, 6);
      assert.deepEqual(file.schema.fields.map(({ name }) => name).sort(), Object.keys(columns).sort());
      for (const [name, type] of Object.entries(flatTypes)) {
        assert.deepEqual(file.schema.fields.find((each) => each.name === name).type, type, name);
      }
      const found = await readAll(file);
      for (const [name, values] of Object.entries(columns)) {assert.deepEqual(found[name], values, name);}
      assert.equal(file.schema.fields.find(({ name }) => name === 'id').nullable, false);
      assert.equal(file.property('hoodie_min_record_key'), 'k0');
      assert.equal(file.property('hoodie_max_record_key'), undefined);
    });
  }

  test('nested columns that Hudi wrote', async () => {
    const file = await open('spark-lists');
    const { _hoodie_record_key: keys, ls, sl } = await readAll(file);
    assert.deepEqual(keys, ['a', 'b', 'c', 'd']);
    const nothing = { a: null, b: null, c: null };
    assert.deepEqual(ls.slice(0, 3), [[{ a: 1, b: 'x', c: [1, 2] }, nothing, nothing, { a: 2, b: 'y', c: [] }], [], null]);
    assert.deepEqual(sl.slice(0, 3), [{ v: ['p', null], w: 7n }, { v: [], w: null }, { v: null, w: null }]);
  });

  test('a vector without all its elements is refused', async () => {
    // Hudi's writer misplaces the vectors after a null one, and Spark cannot read its file either.
    const file = await open('spark-vectors');
    const [group] = file.groups;
    const vector = file.schema.fields.find(({ name }) => name === 'v');
    await assert.rejects(file.readGroup(group, [vector]), isCode('CORRUPT_DATA'));
    const [keys] = await file.readGroup(group, [field('id', 'string')]);
    assert.deepEqual(Array.from(keys), ['a', 'b', 'c']);
  });
});

describe('wanted columns', () => {
  test('missing ones get their default and others the wanted type', async () => {
    const file = await open('types-2.0');
    const wanted = [
      field('i8', 'long'), field('added', 'string', { default: 'none' }), field('other', 'int'),
      field('renamed', 'string', { stored: 'const' }), field('id', 'string', { stored: null }), field('i8', 'int'),
    ];
    const vectors = await file.readGroup(file.groups[0], wanted);
    assert.deepEqual(vectors.map((vector) => Array.from(vector)), [
      [1n, -1n, null, 127n, -128n, 0n], Array(6).fill('none'), Array(6).fill(null), Array(6).fill('same'), Array(6).fill(null),
      [1, -1, null, 127, -128, 0],
    ]);
    await assert.rejects(file.readGroup(file.groups[0], [field('bin', 'int')]), isCode('CORRUPT_DATA'));
  });

  test('timestamps keep their time when the table counts milliseconds', async () => {
    const file = await open('types-2.0');
    const [vector] = await file.readGroup(file.groups[0], [field('tns', 'timestamp_millis')]);
    assert.deepEqual(vector, [-1n, null, 0n, 0n, 0n, 0n]);
    const [micros] = await file.readGroup(file.groups[0], [field('tms', 'timestamp_ntz')]);
    assert.deepEqual(micros, [-1000n, null, 3999000n, 4000000n, 5000n, 6000n]);
  });

  test('a small file takes one read', async () => {
    const content = await fixture('types-2.2');
    const reads = [];
    const file = await LanceFile.open({
      size: content.length,
      async read(start, end) {reads.push([start, end]); return content.slice(start, end);},
    });
    await readAll(file);
    assert.deepEqual(reads, [[0, content.length]]);
  });
});

describe('row groups', () => {
  test('a long file comes in parts, also where its pages end elsewhere', async () => {
    const flat = await open('groups-2.0');
    assert.deepEqual(flat.groups, [{ index: 0, start: 0, rows: 131072 }, { index: 1, start: 131072, rows: 8928 }]);
    const { b, z } = await readAll(flat);
    assert.ok(b.length === 140000 && b.every((value, row) => value === (row % 3 === 0)));
    assert.ok(z.length === 140000 && z.every((value) => value === null));

    const { n, l } = await readAll(await open('groups-2.2'));
    assert.ok(n.every((value, row) => value === BigInt(Math.floor(row / 7000))));
    const list = (row) => row % 7000 === 6999 ? [Math.floor(row / 7000), null] : row % 7000 > 3500 ? null : [];
    for (const row of [0, 3500, 3501, 6999, 7000, 131070, 131071, 131072, 139999]) {assert.deepEqual(l[row], list(row));}
    assert.equal(l.filter((value) => value === null).length, 20 * 3498);
  });

  test('parts can be read in any order', async () => {
    const file = await open('groups-2.2');
    const [first, second] = file.groups;
    const [late] = await file.readGroup(second, file.schema.fields);
    const [early] = await file.readGroup(first, file.schema.fields);
    assert.equal(late[late.length - 1], 19n);
    assert.equal(early[0], 0n);
  });
});

describe('blobs', () => {
  const outOfLine = { type: 'OUT_OF_LINE', data: null, reference: { external_path: '/a', offset: 1n, length: null, managed: false } };
  const inline = (data) => ({ type: 'INLINE', data, reference: null });
  for (const version of ['2.0', '2.1']) {
    test(`their bytes in Lance ${version}`, async () => {
      const file = await open(`blobs-${version}`);
      assert.equal(file.schema.fields[1].type, 'blob');
      const { p } = await readAll(file);
      assert.deepEqual(p, [inline(text('hello')), null, outOfLine, inline(bytes()), inline(text('x'.repeat(3000))), inline(null)]);
    });

    test(`references into the file in Lance ${version}`, async () => {
      const { p } = await readAll(await open(`blobs-${version}`, 'file:/t/f.lance'));
      const content = await fixture(`blobs-${version}`);
      const [hello, missing, elsewhere, empty, long] = p;
      assert.equal(missing, null);
      assert.deepEqual(elsewhere, outOfLine);
      for (const [blob, value] of [[hello, 'hello'], [empty, ''], [long, 'x'.repeat(3000)]]) {
        const { external_path: path, offset, length, managed } = blob.reference;
        assert.deepEqual([blob.type, blob.data, path, managed], ['INLINE', null, 'file:/t/f.lance', true]);
        assert.deepEqual(content.slice(Number(offset), Number(offset + length)), text(value));
      }
    });
  }
});

describe('errors', () => {
  const read = async (content, location) => {
    const file = await LanceFile.open(bytesSource(content), location);
    for (const group of file.groups) {
      for (const each of file.schema.fields) {await file.readGroup(group, [each]);}
    }
  };
  const isDamage = isCode('CORRUPT_DATA', 'UNSUPPORTED_FEATURE');

  test('counts that the file cannot hold', async () => {
    await assert.rejects(readAll(await open('claims-2.0')), isCode('CORRUPT_DATA'));
    await assert.rejects(open('claims-2.1'), isCode('CORRUPT_DATA'));
  });

  test('cut off files', async () => {
    const content = await fixture('types-2.0');
    for (let size = 0; size < content.length; size += 97) {await assert.rejects(read(content.slice(0, size)), isDamage);}
  });

  for (const name of ['types-2.0', 'types-2.1', 'types-2.2', 'blobs-2.0', 'blobs-2.1']) {
    test(`damaged bytes in ${name}`, async () => {
      const content = await fixture(name);
      let seed = 7;
      const random = (limit) => {
        seed = Math.imul(seed, 1103515245) + 12345 & 0x7fffffff;
        return (seed >>> 8) % limit;
      };
      let failed = 0;
      for (let round = 0; round < 300; round++) {
        const damaged = content.slice();
        for (let count = random(3); count >= 0; count--) {
          // The values are at the front, and what describes them follows.
          damaged[content.length - 1 - random(Math.floor(content.length * 0.8))] = [0, 1, 127, 128, 255, random(256)][random(6)];
        }
        try {await read(damaged, round % 2 ? 'file:/t' : undefined);} catch (error) {
          assert.ok(isDamage(error), error.stack);
          failed++;
        }
      }
      assert.ok(failed > 30);
    });
  }

  test('failures of the storage stay what they are', async () => {
    const failure = new Error('connection lost');
    await assert.rejects(LanceFile.open({ size: 100, read: async () => {throw failure;} }), (error) => error === failure);
  });

  test('a stopped read', async () => {
    const file = await open('types-2.0');
    const reason = new Error('enough');
    await assert.rejects(file.readGroup(file.groups[0], file.schema.fields, AbortSignal.abort(reason)), (error) => error === reason);
  });

  test('a missing lance-typescript', async () => {
    const hooks = registerHooks({
      resolve(name, context, next) {
        if (name === 'lance-typescript') {throw Object.assign(new Error('Cannot find package'), { code: 'ERR_MODULE_NOT_FOUND' });}
        return next(name, context);
      },
    });
    try {
      await assert.rejects(open('types-2.0'), { code: 'INVALID_OPERATION', message: /npm install lance-typescript/ });
    } finally {hooks.deregister();}
  });
});
