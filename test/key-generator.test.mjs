import assert from 'node:assert/strict';
import { test } from 'node:test';
import { keyGenerator, splitRecordKey } from '../dist/key-generator.js';
import { TableConfig } from '../dist/table-config.js';
import { dateFormatter, dateParser } from '../dist/time-format.js';

// Every expected value here was written by Hudi 1.2.1 on Spark.
const decimal = (precision, scale) => ({ type: 'decimal', precision, scale });
const types = {
  boolean: ['boolean', [true, false], ['true', 'false']],
  int: ['int', [7, -2147483648], ['7', '-2147483648']],
  long: ['long', [9007199254740993n, -5n], ['9007199254740993', '-5']],
  float: ['float', [1.5, 1e10, Math.fround(0.1), Math.fround(1e-5)], ['1.5', '1.0E10', '0.1', '1.0E-5']],
  double: ['double', [1, 1e21, 0.1], ['1.0', '1.0E21', '0.1']],
  'decimal(10,2)': [decimal(10, 2), [1001n, 0n, -550n], ['10.01', '0.00', '-5.50']],
  'decimal(20,8)': [decimal(20, 8), [1n, 0n, 150000000n], ['1E-8', '0E-8', '1.50000000']],
  'decimal(10,0)': [decimal(10, 0), [100n, 0n], ['100', '0']],
  date: ['date', [20090, -1], ['2025-01-02', '1969-12-31']],
  timestamp: ['timestamp', [1735787045678901n, 1735776000000000n, -500000n], ['1735787045678901', '1735776000000000', '-500000']],
  'timestamp without zone': ['timestamp_ntz', [1735787045678901n], ['1735787045678901']],
  binary: ['binary', [Uint8Array.of(97, 98), Uint8Array.of(255, 0)], ['6162', 'ff00']],
  string: ['string', ['a b', 'x/y=z:%é', '2025-01-02', 'a,b:c', ' '], ['a b', 'x/y=z:%é', '2025-01-02', 'a,b:c', ' ']],
};

function generate(columns, rows, properties) {
  const fields = Object.entries(columns).map(([name, type]) => ({ name, type, nullable: true }));
  const { key, partition } = keyGenerator(new TableConfig(new Map(Object.entries(properties))), fields);
  const data = fields.map((_, index) => rows.map((row) => row[index]));
  return rows.map((_, row) => [key?.(data, row), partition(data, row)]);
}

const keys = 'hoodie.table.recordkey.fields';
const parts = 'hoodie.table.partition.fields';
const hive = { 'hoodie.datasource.write.hive_style_partitioning': 'true' };
const encoded = { 'hoodie.datasource.write.partitionpath.urlencode': 'true' };
const kind = (type) => ({ 'hoodie.table.keygenerator.type': type });

for (const [name, [type, values, expected]] of Object.entries(types)) {
  test(`keys and folders of ${name} columns`, () => {
    assert.deepEqual(generate({ v: type }, values.map((value) => [value]), { [keys]: 'v' }).map(([key]) => key), expected);
    const rows = [...values, null].map((value) => ['k', value]);
    const folders = generate({ k: 'string', v: type }, rows, { [keys]: 'k', [parts]: 'v', ...hive, ...encoded }).map(([, folder]) => folder);
    const wanted = name === 'string' ? ['a b', 'x%2Fy%3Dz%3A%25é', '2025-01-02', 'a,b%3Ac', ' '] : expected;
    assert.deepEqual(folders, [...wanted, '__HIVE_DEFAULT_PARTITION__'].map((text) => `v=${text}`));
  });
}

test('readable timestamps in keys', () => {
  const properties = { [keys]: 'v', 'hoodie.datasource.write.keygenerator.consistent.logical.timestamp.enabled': 'true' };
  const rows = [[1735787045678901n], [1735776000000000n], [-500000n]];
  const zone = process.env.TZ;
  process.env.TZ = 'UTC';
  try {
    assert.deepEqual(generate({ v: 'timestamp' }, rows, properties).map(([key]) => key),
      ['2025-01-02 03:04:05.678', '2025-01-02 00:00:00.0', '1969-12-31 23:59:59.5']);
  } finally {
    if (zone === undefined) {delete process.env.TZ;} else {process.env.TZ = zone;}
  }
});

test('keys and folders of several columns', () => {
  const columns = { a: 'string', b: 'int' };
  const rows = [['a', 1], [null, 2], ['', 3], ['x', null], ['a,b:c', 5]];
  const found = generate(columns, rows, { [keys]: 'a,b' }).map(([key]) => key);
  assert.deepEqual(found, ['a:a,b:1', 'a:__null__,b:2', 'a:__empty__,b:3', 'a:x,b:__null__', 'a:a,b:c,b:5']);
  assert.deepEqual(splitRecordKey('a:__empty__,b:3', ['a', 'b']), ['', '3']);
  assert.deepEqual(splitRecordKey('a:x,b:__null__', ['a', 'b']), ['x', null]);
  assert.deepEqual(generate({ n: 'int', ...columns }, rows.slice(0, 4).map((row, n) => [n, ...row]), { [keys]: 'n', [parts]: 'a,b' }), [
    ['n:0', 'a/1'], ['n:1', '__HIVE_DEFAULT_PARTITION__/2'], ['n:2', '__HIVE_DEFAULT_PARTITION__/3'], ['n:3', 'x/__HIVE_DEFAULT_PARTITION__'],
  ]);
  assert.throws(() => generate(columns, [[null, null]], { [keys]: 'a,b' }), { code: 'INVALID_ARGUMENT' });
  assert.throws(() => generate(columns, [['', 1]], { [keys]: 'a' }), { code: 'INVALID_ARGUMENT' });
});

test('nested columns, dates with slashes and tables without keys', () => {
  const struct = (fields) => ({ type: 'struct', fields: Object.entries(fields).map(([name, type]) => ({ name, type, nullable: true })) });
  assert.deepEqual(generate({ v: struct({ a: 'string', b: struct({ c: 'int' }) }) }, [[{ a: 'q', b: { c: 5 } }]], { [keys]: 'v.a', [parts]: 'v.b.c' }), [['q', '5']]);
  const slashes = { [parts]: 'v', 'hoodie.datasource.write.slash.separated.date.partitioning': 'true' };
  assert.deepEqual(generate({ v: 'string' }, [['2025-01-02'], ['a-b'], ['-x'], ['..-a']], slashes),
    [[undefined, '2025/01/02'], [undefined, 'a/b'], [undefined, '-x'], [undefined, '..-a']]);
  for (const value of ['..', 'a/../b', '/a', 'a/', '.hoodie']) {
    assert.throws(() => generate({ v: 'string' }, [[value]], { [parts]: 'v' }), { code: 'INVALID_ARGUMENT' });
  }
});

const time = (settings) => ({
  [keys]: 'k', [parts]: 'v', ...kind('TIMESTAMP'),
  ...Object.fromEntries(Object.entries(settings).map(([key, value]) => [`hoodie.keygen.timebased.${key}`, value])),
});
const timeCases = [
  ['milliseconds', 'long', { 'timestamp.type': 'EPOCHMILLISECONDS', 'output.dateformat': 'yyyy/MM/dd HH' }, [1735787045678n, 0n, null], ['2025/01/02 03', '1970/01/01 00', '1970/01/01 00']],
  ['microseconds', 'long', { 'timestamp.type': 'EPOCHMICROSECONDS', 'output.dateformat': 'yyyyMMdd' }, [1735787045678901n, null], ['20250102', '19700101']],
  ['seconds', 'long', { 'timestamp.type': 'UNIX_TIMESTAMP', 'output.dateformat': 'yyyy-MM-dd-HH-mm-ss' }, [1735787045n, -1n], ['2025-01-02-03-04-05', '1969-12-31-23-59-59']],
  ['seconds in a zone', 'long', { 'timestamp.type': 'UNIX_TIMESTAMP', 'output.dateformat': "yyyy-MM-dd'T'HH:mm:ssZ", 'output.timezone': 'America/New_York' }, [1735787045n], ['2025-01-01T22:04:05-0500']],
  ['days', 'long', { 'timestamp.type': 'SCALAR', 'timestamp.scalar.time.unit': 'DAYS', 'output.dateformat': 'E MMM d yy' }, [20000n], ['Fri Oct 4 24']],
  ['texts', 'string', { 'timestamp.type': 'DATE_STRING', 'input.dateformat': 'yyyy-MM-dd HH:mm:ss,yyyy-MM-dd', 'output.dateformat': 'yyyy/MM/dd' }, ['2025-01-02 03:04:05', '2025-01-02', null], ['2025/01/02', '2025/01/02', '1970/01/01']],
  ['texts with a zone', 'string', { 'timestamp.type': 'DATE_STRING', 'input.dateformat': "yyyy-MM-dd'T'HH:mm:ssZ", 'input.dateformat.list.delimiter.regex': '', 'output.dateformat': 'yyyyMMddHH', 'output.timezone': 'GMT' }, ['2025-01-02T03:04:05Z', '2025-01-02T23:04:05-0500'], ['2025010203', '2025010304']],
  ['a mix', 'string', { 'timestamp.type': 'MIXED', 'input.dateformat': 'yyyy-MM-dd', 'output.dateformat': 'yyyyMM' }, ['2025-01-02'], ['202501']],
  ['timestamps', 'timestamp', { 'timestamp.type': 'EPOCHMICROSECONDS', 'output.dateformat': 'yyyyMMdd' }, [1735787045678901n], ['20250102']],
  ['dates', 'date', { 'timestamp.type': 'SCALAR', 'timestamp.scalar.time.unit': 'DAYS', 'output.dateformat': 'yyyyMMdd' }, [20090], ['20250102']],
  ['doubles', 'double', { 'timestamp.type': 'UNIX_TIMESTAMP', 'output.dateformat': 'yyyyMMdd' }, [1735787045.7], ['20250102']],
];
for (const [name, type, settings, values, expected] of timeCases) {
  test(`folders by the time of ${name}`, () => {
    const rows = values.map((value) => ['k', value]);
    const properties = { 'output.timezone': 'UTC', 'input.timezone': name === 'texts with a zone' ? '' : 'UTC', ...settings };
    assert.deepEqual(generate({ k: 'string', v: type }, rows, time(properties)).map(([, folder]) => folder), expected);
  });
}

test('custom key generators', () => {
  const columns = { n: 'int', a: 'string', b: 'long' };
  const rows = [[0, 'a', 1735787045n], [1, null, 0n]];
  const settings = {
    ...kind('CUSTOM'), [parts]: 'a:SIMPLE,b:TIMESTAMP', 'hoodie.keygen.timebased.timestamp.type': 'UNIX_TIMESTAMP',
    'hoodie.keygen.timebased.output.dateformat': 'yyyyMMdd', 'hoodie.keygen.timebased.output.timezone': 'UTC',
  };
  assert.deepEqual(generate(columns, rows, { ...settings, [keys]: 'n' }), [['0', 'a/20250102'], ['1', '__HIVE_DEFAULT_PARTITION__/19700101']]);
  assert.deepEqual(generate(columns, rows, { ...settings, ...hive, [keys]: 'n,a' }),
    [['n:0,a:a', 'a=a/b=20250102'], ['n:1,a:__null__', 'a=__HIVE_DEFAULT_PARTITION__/b=19700101']]);
});

test('date patterns', () => {
  const ms = Date.UTC(2025, 0, 2, 15, 4, 5, 67);
  const cases = {
    "yyyy-MM-dd'T'HH:mm:ss.SSS": '2025-01-02T15:04:05.067', 'EEEE, MMMM d': 'Thursday, January 2', 'h a': '3 PM', "''yy''": "'25'", DDD: '002',
    "xxxx-'W'ww-e": '2025-W01-4', ZZ: '+00:00', K: '3', k: '15',
  };
  for (const [pattern, text] of Object.entries(cases)) {assert.equal(dateFormatter(pattern)(ms, 'UTC'), text, pattern);}
  assert.equal(dateFormatter('yyyy-MM-dd HH:mm Z')(ms, 'Asia/Kolkata'), '2025-01-02 20:34 +0530');
  assert.equal(dateFormatter('HH:mm')(Date.UTC(2025, 6, 1), '+02:30'), '02:30');
  for (const pattern of ["yyyy-MM-dd'T'HH:mm:ss.SSS", 'yyyyMMddHHmmssSSS', 'MMM d, yyyy h:mm:ss a.SSS', 'yyyy-DDD HH:mm:ss,SSS', 'yy/M/d H:m:s.SSS']) {
    assert.equal(dateParser(pattern)(dateFormatter(pattern)(ms, 'America/New_York'), 'America/New_York')?.ms, ms, pattern);
  }
  assert.equal(dateParser('yyyy-MM-dd')('2025-02-30', 'UTC'), undefined);
  assert.equal(dateParser('yyyy-MM-dd')('2025-02-03x', 'UTC'), undefined);
  assert.throws(() => dateFormatter('yyyy-bb'), { code: 'INVALID_ARGUMENT' });
});
