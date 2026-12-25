import assert from 'node:assert/strict';
import { describe, test } from 'node:test';
import { HudiError } from '../dist/errors.js';
import { bytesSource, ParquetFile } from '../dist/parquet-read.js';
import { parquetCodec, ParquetFileWriter } from '../dist/parquet-write.js';

const field = (name, type, nullable = true) => ({ name, type, nullable });
const bytes = (...values) => new Uint8Array(values);
const long = 'x'.repeat(100);

const columns = [
  [field('id', 'string', false), (i) => `k${i}`],
  [field('text', 'string'), (i) => i % 7 ? `${long}é${i}` : null],
  [field('flag', 'boolean'), (i) => i % 3 ? i % 2 === 0 : null],
  [field('int', 'int'), (i) => i - 500],
  [field('long', 'long'), (i) => BigInt(i) * 10n ** 12n],
  [field('float', 'float'), (i) => Math.fround(i / 3)],
  [field('gaps', 'double'), (i) => i === 5 ? Number.NaN : i / 7],
  [field('double', 'double'), (i) => -i / 7],
  [field('binary', 'binary'), (i) => bytes(i & 255, 1)],
  [field('date', 'date'), (i) => i],
  [field('timestamp', 'timestamp'), (i) => BigInt(i) * 1000n + 1n],
  [field('timestampMillis', 'timestamp_millis'), (i) => BigInt(i)],
  [field('ntz', 'timestamp_ntz'), (i) => BigInt(i)],
  [field('ntzMillis', 'timestamp_ntz_millis'), (i) => BigInt(i)],
  [field('timeMillis', 'time_millis'), (i) => i],
  [field('timeMicros', 'time_micros'), (i) => BigInt(i)],
  [field('uuid', 'uuid'), (i) => `0000-${i}`],
  [field('price', { type: 'decimal', precision: 10, scale: 2 }), (i) => i % 5 ? BigInt(i) * -37n : null],
  [field('wide', { type: 'decimal', precision: 38, scale: 10 }), (i) => BigInt(i) * 10n ** 30n],
  [field('fixed', { type: 'fixed', size: 3 }), (i) => bytes(1, 2, i & 255)],
  [field('enum', { type: 'enum', symbols: ['A', 'B'] }), (i) => 'AB'[i % 2]],
  [field('vector', { type: 'vector', dimension: 2, element: 'float' }), (i) => new Uint8Array(new Float32Array([i, 1]).buffer)],
  [field('list', { type: 'array', element: 'string', elementNullable: true }),
    (i) => i % 4 ? Array.from({ length: i % 5 }, (_, j) => j % 2 ? null : `e${j}`) : null],
  [field('lists', { type: 'array', element: { type: 'array', element: 'int', elementNullable: false }, elementNullable: true }), (i) => [[i], null, []]],
  [field('map', { type: 'map', value: 'long', valueNullable: true }), (i) => new Map([['a', BigInt(i)], ['b', null]])],
  [field('struct', { type: 'struct', fields: [field('x', 'int'), field('m', { type: 'map', value: { type: 'decimal', precision: 5, scale: 1 }, valueNullable: true })] }),
    (i) => i % 2 ? { x: i, m: new Map([['q', 5n]]) } : null],
  [field('blob', 'blob'), (i) => i % 2 ? { type: 'INLINE', data: bytes(i & 255), reference: null } : null],
  [field('empty', 'string'), () => null],
];

const options = { codec: 'zstd', level: '1', pageBytes: 1 << 20, dictionary: true, distinct: new Set(['id']), groupRows: 300 };

/** Internal structs can come without a prototype. */
const plain = (value) => value?.constructor === undefined && value !== null && value !== undefined ? { ...value } : value;

const readBack = async (file, column) => {
  const values = [];
  for (const group of file.groups) {
    const [vector] = await file.readGroup(group, [column]);
    for (let row = 0; row < group.rows; row++) {values.push(vector[row] ?? null);}
  }
  return values;
};

describe('Parquet files', () => {
  const count = 1000;
  const data = columns.map(([, value]) => Array.from({ length: count }, (_, row) => value(row)));
  const write = (more = {}) => {
    const writer = new ParquetFileWriter({ type: 'struct', name: 'hoodie.t.t_record', fields: columns.map(([column]) => column) }, { ...options, ...more });
    writer.append(data.map((values) => values.slice(0, 50)), 50);
    writer.append(data.map((values) => values.slice(50)), count - 50);
    return writer.finish([['hello', 'world']]);
  };

  for (const codec of ['zstd', 'gzip', 'snappy', 'uncompressed']) {
    test(`every type comes back as it was written with ${codec}`, async () => {
      const written = write({ codec, level: undefined });
      assert.equal(written.rows, count);
      const file = await ParquetFile.open(bytesSource(written.bytes));
      assert.deepEqual(file.groups.map(({ rows }) => rows), [300, 300, 300, 100]);
      assert.equal(file.property('hello'), 'world');
      for (const [index, [column]] of columns.entries()) {
        const found = await readBack(file, column);
        for (let row = 0; row < count; row++) {assert.deepEqual(plain(found[row]), data[index][row], `${column.name} in row ${row}`);}
      }
    });
  }

  test('the summary of a column has exact bounds and counts', () => {
    const { columns: found } = write();
    const range = (name) => {
      const { min, max, nulls, values } = found.get(name);
      return [min, max, nulls, values];
    };
    assert.deepEqual(range('id'), ['k0', 'k999', 0, count]);
    assert.deepEqual(range('text'), [`${long}é1`, `${long}é999`, 143, count]);
    assert.deepEqual(range('int'), [-500, 499, 0, count]);
    assert.deepEqual(range('price'), [-36_963n, -37n, 200, count]);
    assert.deepEqual(range('fixed'), [bytes(1, 2, 0), bytes(1, 2, 255), 0, count]);
    assert.deepEqual(range('empty'), [undefined, undefined, count, count]);
    assert.equal(found.has('map'), false);
  });

  test('a value that is not a number is the biggest one, and stays out of the footer', async () => {
    const { bytes: file, columns: found } = write();
    assert.equal(found.get('gaps').min, 0);
    assert.equal(found.get('gaps').max, Number.NaN);
    const stored = await ParquetFile.open(bytesSource(file));
    assert.equal(stored.ranges(stored.groups[0])('gaps', 'double')?.min, undefined);
  });

  test('an empty file keeps its schema', async () => {
    const writer = new ParquetFileWriter({ type: 'struct', fields: [field('id', 'string', false)] }, options);
    const file = await ParquetFile.open(bytesSource(writer.finish([]).bytes));
    assert.deepEqual(file.schema.fields.map(({ name }) => name), ['id']);
    assert.equal(file.groups.reduce((sum, { rows }) => sum + rows, 0), 0);
  });

  test('codecs go by the names of Hudi', () => {
    assert.equal(parquetCodec('GZIP'), 'gzip');
    assert.equal(parquetCodec(''), 'uncompressed');
    assert.throws(() => parquetCodec('rar'), (error) => error instanceof HudiError && error.code === 'INVALID_ARGUMENT');
  });
});
