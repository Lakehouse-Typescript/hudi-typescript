import assert from 'node:assert/strict';
import { test } from 'node:test';
import { statsRange } from '../dist/column-range.js';
import { Condition } from '../dist/predicate.js';

test('ranges of floats end at their maximum, unless hudi-rs wrote the file', () => {
  const field = { name: 'v', type: 'double', nullable: true };
  const canMatch = (file, where) => {
    const bound = (value) => ({ type: 'double', value });
    const range = statsRange({ file, min: bound(1), max: bound(3), nulls: 0, values: 3 }, 'double');
    return Condition.parse(where, [field]).match(() => range) !== 'none';
  };
  for (const file of ['a-0_1-0-1_20260101000000000.parquet', 'a-0_0-28-26_20260101000000000.parquet', '.a-0_20260101000000000.log.1_0-0-1']) {
    assert.deepEqual([canMatch(file, 'v > 3'), canMatch(file, 'v > 2'), canMatch(file, 'v < 1')], [false, true, false], file);
  }
  for (const file of ['a-0_0-0-0_20260101000000000.parquet', '.a-0_20260101000000000.log.1_0-0-0']) {
    assert.deepEqual([canMatch(file, 'v > 3'), canMatch(file, 'v > 2'), canMatch(file, 'v < 1')], [true, true, false], file);
  }
});
