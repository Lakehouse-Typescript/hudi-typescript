import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { describe, test } from 'node:test';
import {
  BLOOM_FILTER_FOOTER_KEY, BLOOM_FILTER_TYPE_FOOTER_KEY, createBloomFilter, MAX_RECORD_KEY_FOOTER_KEY,
  MIN_RECORD_KEY_FOOTER_KEY, OLD_BLOOM_FILTER_FOOTER_KEY, parseBloomFilter,
} from '../dist/bloom-filter.js';
import { HudiError } from '../dist/errors.js';

// Filters serialized by Hudi 1.2.1 for Java. `falsePositives` lists each i for which "absent-<i>" seems to be in it.
const fixtures = JSON.parse(await readFile(new URL('fixtures/codecs/bloom-filters.json', import.meta.url), 'utf8'));
const key = (index) => [`id-${index}`, `Straße/${index}`, `東京-${index}`, `🚲${index}`, `Ａ${index}`][index % 5];
const keys = (count) => Array.from({ length: count }, (_, index) => key(index));
const isCode = (code) => (error) => error instanceof HudiError && error.code === code;

const changeByte = (text, offset, change) => {
  const bytes = Buffer.from(text, 'base64');
  bytes[offset] = change(bytes[offset]);
  return bytes.toString('base64');
};

describe('Bloom filters of Java', () => {
  for (const [index, fixture] of fixtures.filters.entries()) {
    const { type, numEntries, errorRate, maxEntries, falsePositives, text } = fixture;
    const name = `${index}: ${type} for ${numEntries} keys at ${errorRate}, up to ${maxEntries}, with ${fixture.keys}`;

    test(`${name} is written the same`, () => {
      const filter = createBloomFilter(numEntries, errorRate, maxEntries, type);
      for (const each of keys(fixture.keys)) {filter.add(each);}
      assert.equal(filter.type, type);
      assert.equal(filter.serialize(), text);
    });

    test(`${name} answers the same`, () => {
      const filter = parseBloomFilter(text, type);
      assert.equal(filter.serialize(), text);
      for (const each of keys(fixture.keys)) {assert.ok(filter.mightContain(each), each);}
      const found = Array.from({ length: 2000 }, (_, i) => i).filter((i) => filter.mightContain(`absent-${i}`));
      assert.deepEqual(found, falsePositives);
    });
  }

  test('Jenkins hashes, with and without a version', () => {
    const { text, unversioned } = fixtures.jenkins;
    const filter = parseBloomFilter(unversioned);
    assert.equal(filter.serialize(), text);
    assert.equal(parseBloomFilter(text).serialize(), text);
    for (const each of keys(fixtures.jenkins.keys)) {
      assert.ok(filter.mightContain(each), each);
      filter.add(each);
    }
    assert.equal(filter.serialize(), text);
  });
});

describe('Bloom filters', () => {
  test('hold every key, and few others', () => {
    for (const type of ['SIMPLE', 'DYNAMIC_V0']) {
      const filter = createBloomFilter(2000, 0.01, 10_000, type);
      const added = Array.from({ length: type === 'SIMPLE' ? 2000 : 10_000 }, () => crypto.randomUUID());
      for (const each of added) {filter.add(each);}
      const copy = parseBloomFilter(filter.serialize(), type);
      assert.ok(added.every((each) => filter.mightContain(each) && copy.mightContain(each)));
      const wrong = Array.from({ length: 10_000 }, () => crypto.randomUUID()).filter((each) => copy.mightContain(each));
      assert.ok(wrong.length < 1000, `${wrong.length} of 10000`);
    }
  });

  test('take long keys and halves of surrogate pairs', () => {
    const filter = createBloomFilter(10, 1e-9, 10, 'SIMPLE');
    for (const each of ['x'.repeat(100_000), '\ud800', 'é'.repeat(5000)]) {
      assert.ok(!filter.mightContain(each));
      filter.add(each);
      assert.ok(filter.mightContain(each));
    }
    assert.ok(filter.mightContain('\ufffd'), 'half a pair is encoded as U+FFFD');
  });

  test('treat an empty key as Java does', () => {
    const filter = createBloomFilter(10, 0.01, 10);
    assert.equal(filter.type, 'DYNAMIC_V0');
    assert.throws(() => filter.add(''), isCode('INVALID_ARGUMENT'));
    assert.ok(filter.mightContain(''));
  });

  test('reject impossible settings', () => {
    for (const settings of [[0, 0.1, 1], [1.5, 0.1, 1], [10, 0, 10], [10, 1, 10], [10, NaN, 10], [10, 0.1, 1.5]]) {
      assert.throws(() => createBloomFilter(...settings), isCode('INVALID_ARGUMENT'), String(settings));
    }
    assert.throws(() => createBloomFilter(10, 0.1, 10, 'CUCKOO'), isCode('UNSUPPORTED_FEATURE'));
    assert.throws(() => parseBloomFilter(fixtures.filters[0].text, 'CUCKOO'), isCode('UNSUPPORTED_FEATURE'));
  });

  test('of the wrong type, cut short or with a damaged header are corrupt', () => {
    const { filters } = fixtures;
    const simple = filters.find(({ type, numEntries }) => type === 'SIMPLE' && numEntries === 10);
    const dynamic = filters.find(({ type, maxEntries }) => type === 'DYNAMIC_V0' && maxEntries === 35);
    assert.throws(() => parseBloomFilter(dynamic.text, 'SIMPLE'), isCode('CORRUPT_DATA'));
    assert.throws(() => parseBloomFilter(simple.text, 'DYNAMIC_V0'), isCode('CORRUPT_DATA'));
    assert.throws(() => parseBloomFilter('not a filter!', 'SIMPLE'), isCode('CORRUPT_DATA'));
    for (const { text, type } of [simple, dynamic]) {
      const bytes = Buffer.from(text, 'base64');
      for (let length = 0; length < bytes.length; length++) {
        const cut = bytes.subarray(0, length).toString('base64');
        assert.throws(() => parseBloomFilter(cut, type), isCode('CORRUPT_DATA'), `${type} cut to ${length}`);
      }
      // Version, number of hashes, type of hash, and number of bits. A small change to the hashes goes unnoticed.
      for (const offset of [0, 1, 2, 3, 4, 5, 6, 8, 9, 10, 11]) {
        const damaged = changeByte(text, offset, (byte) => byte ^ 0x80);
        assert.throws(() => parseBloomFilter(damaged, type), isCode('CORRUPT_DATA'), `${type} at ${offset}`);
      }
    }
  });

  test('have the footer keys of Hudi', () => {
    assert.deepEqual([
      BLOOM_FILTER_FOOTER_KEY, OLD_BLOOM_FILTER_FOOTER_KEY, BLOOM_FILTER_TYPE_FOOTER_KEY, MIN_RECORD_KEY_FOOTER_KEY,
      MAX_RECORD_KEY_FOOTER_KEY,
    ], [
      'org.apache.hudi.bloomfilter', 'com.uber.hoodie.bloomfilter', 'hoodie_bloom_filter_type_code',
      'hoodie_min_record_key', 'hoodie_max_record_key',
    ]);
  });
});
