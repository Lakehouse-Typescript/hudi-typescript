import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { test } from 'node:test';
import { indexHash, javaHash, md5, shardOf, xxHash64 } from '../dist/hash.js';

const text = '0123456789abcdefghijklmnopqrstuvwxyz'.repeat(4);
const vectors = [
  [0, '0d6fde68d55b45da'], [1, 'd3acdda7209fdc98'], [3, '5dc2e43ea8a11e33'], [4, '7064d9efd92b8dcd'], [7, '1fa58565e366ec35'],
  [8, '73d267796fd36ce7'], [12, '7e7626620ff3f77e'], [31, '7f373204dc99198d'], [32, '557ae065dfca6bc9'], [33, '961bad566e5ed63f'],
  [63, 'ac0ecdd2b882de02'], [64, '759562bd96d747ad'], [100, '9a04eefc68dbbf41'], [144, 'bc4e98f53a48783c'],
];
const encode = (value) => new TextEncoder().encode(value);

test('xxHash64 of every kind of length', () => {
  assert.equal(xxHash64(encode('abc'), 0n), 0x44bc2cf5ad770999n);
  // From the reference implementation, with the seed of Hudi's indexes.
  for (const [length, hash] of vectors) {assert.equal(Buffer.from(indexHash(text.slice(0, length))).toString('hex'), hash, `${length} bytes`);}
});

test('names in index keys, as Spark writes them', () => {
  assert.deepEqual(['cnt', 'part=p1'].map((name) => Buffer.from(indexHash(name)).toString('base64')), ['si9R0ZFE8dU=', 'tssgLg9E7p0=']);
});

test('MD5 of every length up to three blocks', () => {
  for (let length = 0; length < 192; length++) {
    const bytes = Uint8Array.from({ length }, (_, index) => index * 7 + length);
    assert.equal(Buffer.from(md5(bytes)).toString('hex'), createHash('md5').update(bytes).digest('hex'), `${length} bytes`);
  }
});

test('hashes of Java', () => {
  assert.deepEqual(['', 'a', 'Hudi', 'polygenelubricants', 'é😀'].map(javaHash), [0, 97, 2260594, -2147483648, 1996812]);
  // The absolute value of the smallest int is itself in Java.
  assert.equal(shardOf('polygenelubricants', 10), 8);
  assert.equal(shardOf('a', 1), 0);
});
