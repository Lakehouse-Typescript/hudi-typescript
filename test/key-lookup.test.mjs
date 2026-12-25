import assert from 'node:assert/strict';
import { test } from 'node:test';
import { KeyLookup } from '../dist/key-lookup.js';

for (const [name, key] of [
  ['counters', (n) => `trip-${n}`], ['a common end', (n) => `${n}-of-the-same-table`], ['one letter', (n) => String.fromCharCode(n + 32)], ['any text', (n) => 'ä€😀'.repeat(n % 5) + String(n)],
]) {
  test(`finds the keys it was given and no others: ${name}`, () => {
    for (const size of [0, 1, 40, 5000]) {
      const lookup = new KeyLookup(new Map(Array.from({ length: size }, (_, n) => [key(n), n])));
      for (let n = 0; n < size * 3 + 10; n++) {assert.equal(lookup.get(key(n)), n < size ? n : undefined);}
    }
  });
}
