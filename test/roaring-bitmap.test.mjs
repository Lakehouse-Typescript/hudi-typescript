import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { describe, test } from 'node:test';
import { HudiError } from '../dist/errors.js';
import { decodePositions, encodePositions } from '../dist/roaring-bitmap.js';

// Texts written by LogReaderUtils.encodePositions of Hudi 1.2.1 for Java.
const fixtures = JSON.parse(await readFile(new URL('fixtures/codecs/positions.json', import.meta.url), 'utf8'));
const range = (count, map = (index) => index) => Array.from({ length: count }, (_, index) => map(index));
const positions = {
  empty: [],
  one: [0],
  'several containers': [5, 65535, 65536, 200000, 2 ** 32 + 3, 7 * 2 ** 32 + 65536, 2 ** 40],
  sparse: range(400, (index) => index * index * 3),
  'every second': range(5000, (index) => index * 2),
  runs: range(9000).filter((index) => index % 1000 > 300),
  'full container': range(70_000),
};
const isCode = (code) => (error) => error instanceof HudiError && error.code === code;

describe('record positions', () => {
  for (const [name, expected] of Object.entries(positions)) {
    test(`${name}: written and read as in Java`, () => {
      assert.equal(encodePositions(expected), fixtures[name]);
      assert.equal(encodePositions(Float64Array.from(expected)), fixtures[name]);
      assert.deepEqual([...decodePositions(fixtures[name])], expected);
    });
  }

  test('survive random round trips', () => {
    for (let round = 0; round < 150; round++) {
      const values = new Set();
      for (let part = Math.random() * 4; part > 0; part--) {
        const start = Math.floor(Math.random() * 3) * 2 ** 32 + Math.floor(Math.random() * 2 ** 20);
        const step = Math.random() < 0.3 ? 1 : Math.random() * 40;
        for (let index = Math.floor(Math.random() * 9000); index >= 0; index--) {
          values.add(start + Math.floor(index * step));
        }
      }
      const sorted = Float64Array.from(values).sort();
      assert.deepEqual(decodePositions(encodePositions(sorted)), sorted);
    }
  });

  test('store a repeated position once', () => {
    assert.deepEqual([...decodePositions(encodePositions([1, 1, 2, 2, 2]))], [1, 2]);
  });

  test('must be ascending whole numbers', () => {
    for (const wrong of [[2, 1], [-1], [1.5], [NaN], [2 ** 53]]) {
      assert.throws(() => encodePositions(wrong), isCode('INVALID_ARGUMENT'), String(wrong));
    }
  });

  test('that are cut short or damaged never crash', () => {
    for (const name of ['one', 'several containers', 'every second', 'runs', 'full container']) {
      const bytes = Buffer.from(fixtures[name], 'base64');
      for (let length = 0; length < bytes.length; length += Math.max(1, length >> 5)) {
        const cut = bytes.subarray(0, length).toString('base64');
        assert.throws(() => decodePositions(cut), isCode('CORRUPT_DATA'), `${name} cut to ${length}`);
      }
      assert.throws(() => decodePositions(Buffer.concat([bytes, Buffer.alloc(1)]).toString('base64')),
        isCode('CORRUPT_DATA'));
      for (let offset = 0; offset < Math.min(bytes.length, 60); offset++) {
        for (const bit of [1, 0x80]) {
          const damaged = Buffer.from(bytes);
          damaged[offset] ^= bit;
          try {
            const decoded = decodePositions(damaged.toString('base64'));
            const isSorted = decoded.every((value, index) => index === 0 || value > decoded[index - 1]);
            assert.ok(isSorted, `${name} at ${offset}`);
          } catch (error) {
            assert.ok(isCode('CORRUPT_DATA')(error), `${name} at ${offset}: ${error}`);
          }
        }
      }
    }
    assert.throws(() => decodePositions('?'), isCode('CORRUPT_DATA'));
  });
});
