import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { describe, test } from 'node:test';
import { columnFunction } from '../dist/functions.js';

// Made by Spark: see parity/functions.py.
const cases = JSON.parse(await readFile(new URL('fixtures/functions.json', import.meta.url), 'utf8'));
const inside = (type) => ['timestamp', 'timestamp_ntz', 'long'].includes(type) ? BigInt : (value) => value;

describe('functions give what Spark gives', () => {
  for (const name of new Set(cases.map((one) => one.function))) {
    test(name, () => {
      const wrong = [];
      let count = 0;
      for (const { options, type, zone, result, values } of cases.filter((one) => one.function === name)) {
        const { apply, type: own } = columnFunction(name, options, type, zone, 'c');
        const [read, expect] = [inside(type), inside(result)];
        for (const [value, answer] of values) {
          const [found, wanted] = [apply(read(value)), answer === null ? null : expect(answer)];
          count++;
          if (typeof found === 'bigint' || typeof wanted === 'bigint' ? String(found) !== String(wanted) : found !== wanted) {wrong.push({ options, type, zone, value, found, wanted, own });}
        }
      }
      assert.ok(count > 0);
      assert.deepEqual(wrong.slice(0, 5), []);
    });
  }
});

test('patterns that only Java has are refused', () => {
  const refused = (name, options) => assert.throws(() => columnFunction(name, options, 'string', 'UTC', 'c'), { code: 'UNSUPPORTED_FEATURE' }, JSON.stringify(options));
  for (const pattern of ['(?i)a', 'a++', 'a{2}+', '[a[b]]', '[a&&b]', '\\p{L}', '\\Qa', '\\1', '\\bb', '\\07', '[\\s-z]', '[a-\\s]', '[\\S-z]']) {refused('regexp_extract', { pattern, idx: '0' });}
  refused('regexp_replace', { pattern: 'a', replacement: '${w}' });
  for (const format of ['yyyyy', 'QQQ', 'yyyy[-MM]', 'zzz', 'YYYY']) {refused('date_format', { format });}
  for (const format of ['yy-MM-dd', 'yyyy-M-d', 'MM-dd', 'SSS yyyy']) {refused('to_timestamp', { format });}
  const wrong = (name, options, type = 'string') => assert.throws(() => columnFunction(name, options, type, 'UTC', 'c').apply('a'), { code: 'INVALID_ARGUMENT' }, JSON.stringify(options));
  for (const pattern of ['[a', 'a\\', '(a', '*']) {wrong('regexp_extract', { pattern, idx: '0' });}
  wrong('regexp_extract', { pattern: 'a', idx: '1' });
  wrong('substring', { pos: '1' });
  wrong('substring', { pos: 'x', len: '1' });
  refused('soundex', {});
  assert.throws(() => columnFunction('upper', {}, 'int', 'UTC', 'c'), { code: 'UNSUPPORTED_FEATURE' });
});
