import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { describe, test } from 'node:test';
import { createBloomFilter } from '../dist/bloom-filter.js';
import { compareUtf8 } from '../dist/bytes.js';
import { HudiError } from '../dist/errors.js';
import { openHFile, readHFileBytes, writeHFile } from '../dist/hfile.js';

const fixture = async (name) =>
  new Uint8Array(await readFile(new URL(`fixtures/codecs/${name}.hfile`, import.meta.url)));
const encode = (text) => new TextEncoder().encode(text);
const decode = (bytes) => bytes && new TextDecoder().decode(bytes);
const isCode = (code) => (error) => error instanceof HudiError && error.code === code;
const range = (count, map) => Array.from({ length: count }, (_, index) => map(index));

const collect = async (entries) => {
  const list = [];
  for await (const { key, value } of entries) {list.push([key, decode(value)]);}
  return list;
};
const asObjects = (map) => Object.fromEntries([...map].map(([key, value]) => [key, decode(value)]));

/** Reads everything there is, in every way there is. */
const readAll = async (bytes) => {
  const file = await readHFileBytes(bytes);
  const entries = await collect(file.entries());
  const found = await file.lookup([...new Set(entries.map(([key]) => key))].sort(compareUtf8));
  const prefixed = await collect(file.lookupPrefixes(['', 'z']));
  const block = decode(await file.metaBlock('bloomFilter'));
  await file.bloomFilter();
  return JSON.stringify([file.entryCount, entries, asObjects(found), prefixed, asObjects(file.fileInfo), block]);
};

/** A source that counts what is read from it. */
const countingSource = (bytes) => {
  const reads = [];
  return {
    reads,
    size: bytes.length,
    read: (start, end) => {
      reads.push(end - start);
      return Promise.resolve(bytes.slice(start, end));
    },
  };
};

// The hudi-* files come from HFileWriterImpl of Hudi 1.2.1 for Java, the hbase-* files from HBase 2.4.13.
const hudiKeys = range(60, (index) => ['id-', 'Straße/', '東京-', '🚲', 'Ａ'][index % 5] + index).sort(compareUtf8);
const hudiFilter = (count) => {
  const filter = createBloomFilter(count + 1, 0.001, 2 * count + 2, 'DYNAMIC_V0');
  for (const key of hudiKeys.slice(0, count)) {filter.add(key);}
  return filter.serialize();
};
const hudiOptions = (count) => ({
  blockSize: 400,
  createdAt: 1_700_000_000_000,
  fileInfo: new Map([
    ['schema', encode('"string"')],
    ...count === 0 ? [] : [['minRecordKey', encode(hudiKeys[0])], ['maxRecordKey', encode(hudiKeys[count - 1])]],
    ['bloomFilterTypeCode', encode('DYNAMIC_V0')],
  ]),
  metaBlocks: new Map([['bloomFilter', encode(hudiFilter(count))]]),
});
const hudiEntries = hudiKeys.map((key) => ({ key, value: encode(`value of ${key}`) }));

describe('HFiles of Hudi for Java', () => {
  for (const compression of ['none', 'gzip']) {
    test(`with ${compression} compression are read`, async () => {
      const file = await readHFileBytes(await fixture(`hudi-${compression}`));
      const expected = hudiKeys.map((key) => [key, `value of ${key}`]);
      assert.equal(file.entryCount, 60);
      assert.deepEqual(await collect(file.entries()), expected);
      assert.deepEqual(asObjects(await file.lookup(hudiKeys)), Object.fromEntries(expected));
      assert.equal(decode(file.fileInfo.get('schema')), '"string"');
      assert.equal(decode(file.fileInfo.get('minRecordKey')), hudiKeys[0]);
      assert.equal(decode(file.fileInfo.get('maxRecordKey')), hudiKeys.at(-1));
      assert.equal(decode(await file.metaBlock('bloomFilter')), hudiFilter(60));
      assert.equal(await file.metaBlock('other'), undefined);
      const filter = await file.bloomFilter();
      assert.equal(filter.type, 'DYNAMIC_V0');
      assert.ok(hudiKeys.every((key) => filter.mightContain(key)));
      assert.deepEqual(await collect(file.lookupPrefixes(['id-5', '🚲'])),
        expected.filter(([key]) => key.startsWith('id-5') || key.startsWith('🚲')));
    });
  }

  test('are written byte for byte', async () => {
    const bytes = await writeHFile(hudiEntries, { ...hudiOptions(60), compression: 'none' });
    assert.deepEqual(bytes, await fixture('hudi-none'));
  });

  test('with gzip are written with the same contents', async () => {
    const bytes = await writeHFile(hudiEntries, hudiOptions(60));
    assert.equal(await readAll(bytes), await readAll(await fixture('hudi-gzip')));
  });

  test('without records are read, and written without a last key', async () => {
    const java = await readHFileBytes(await fixture('hudi-empty'));
    const own = await readHFileBytes(await writeHFile([], { ...hudiOptions(0), compression: 'none' }));
    for (const file of [java, own]) {
      assert.equal(file.entryCount, 0);
      assert.deepEqual(await collect(file.entries()), []);
      assert.deepEqual(await collect(file.lookupPrefixes(['', 'a'])), []);
      assert.equal((await file.lookup(['', 'a'])).size, 0);
      assert.equal((await file.bloomFilter()).mightContain('a'), false);
    }
    const { 'hfile.LASTKEY': lastKey, ...others } = asObjects(java.fileInfo);
    assert.equal(lastKey, '');
    assert.deepEqual(asObjects(own.fileInfo), others);
  });

  test('from releases that left no space for checksums are read', async () => {
    const file = await readHFileBytes(await fixture('hudi-without-checksum-space'));
    assert.equal(file.entryCount, 1);
    const [[key]] = await collect(file.entries());
    assert.equal(key, '__all_partitions__');
    assert.deepEqual([...(await file.lookup([key])).keys()], [key]);
    assert.ok((await file.bloomFilter()).mightContain(key));
  });
});

describe('HFiles of HBase', () => {
  const expected = range(150, (index) => [`key-${String(index).padStart(4, '0')}`, `value ${index}`]);

  // zstd.hfile is a file of this package whose blocks were compressed again.
  for (const name of ['hbase-snappy', 'hbase-lz4', 'hbase-levels', 'zstd']) {
    test(`${name} is read`, async () => {
      const file = await readHFileBytes(await fixture(name));
      assert.deepEqual(await collect(file.entries()), expected);
      assert.deepEqual(asObjects(await file.lookup(expected.map(([key]) => key))), Object.fromEntries(expected));
      assert.deepEqual(await collect(file.lookupPrefixes(['key-003', 'key-01'])),
        expected.filter(([key]) => key.startsWith('key-003') || key.startsWith('key-01')));
      assert.equal(decode(file.fileInfo.get('custom')), 'x');
    });
  }

  test('whose checksums were never filled in are read, as hudi-rs writes them', async () => {
    const bytes = await writeHFile(range(20, (index) => ({ key: `${index + 10}`, value: encode('x') })));
    for (let start = 0; bytes[start] !== 'T'.charCodeAt(0);) {
      bytes[start + 24] = 2;
      start += 33 + new DataView(bytes.buffer).getInt32(start + 8);
    }
    assert.equal((await collect((await readHFileBytes(bytes)).entries())).length, 20);
  });

  test('with any changed byte fail their checksums, with the offset of the block', async () => {
    for (const name of ['hbase-snappy', 'hbase-lz4']) {
      const bytes = await fixture(name);
      const damaged = bytes.slice();
      damaged[1000] ^= 4;
      const file = await readHFileBytes(damaged);
      await assert.rejects(collect(file.entries()), (error) => {
        assert.match(error.message, /^The HFile block at \d+ does not match its checksum/);
        return isCode('CORRUPT_DATA')(error);
      });
    }
  });
});

describe('looking up keys', () => {
  const entries = range(20_000, (index) => (
    { key: `key-${String(index).padStart(6, '0')}`, value: encode(`value ${index}`) }));

  for (const compression of ['none', 'gzip']) {
    test(`reads few blocks of a file with ${compression} compression`, async () => {
      const source = countingSource(await writeHFile(entries, { compression, blockSize: 1000 }));
      const file = await openHFile(source);
      assert.ok(source.reads.reduce((sum, size) => sum + size) < source.size, 'opening does not read everything');
      source.reads.length = 0;
      const found = await file.lookup(['a', 'key-000100', 'key-000100x', 'key-000101', 'key-001900', 'z']);
      assert.deepEqual(asObjects(found), {
        'key-000100': 'value 100', 'key-000101': 'value 101', 'key-001900': 'value 1900',
      });
      assert.ok(source.reads.length <= 2 && source.reads.every((size) => size < 1200), String(source.reads));
      source.reads.length = 0;
      const prefixed = await collect(file.lookupPrefixes(['key-00012']));
      assert.deepEqual(prefixed.map(([, value]) => value), range(10, (index) => `value ${120 + index}`));
      assert.ok(source.reads.length <= 1 && source.reads.every((size) => size < 3000), String(source.reads));
    });
  }

  test('skips blocks that the Bloom filter rules out', async () => {
    const filter = createBloomFilter(20_000, 1e-9, 20_000);
    for (const { key } of entries) {filter.add(key);}
    const fileInfo = new Map([['bloomFilterTypeCode', encode('DYNAMIC_V0')]]);
    const metaBlocks = new Map([['bloomFilter', encode(filter.serialize())]]);
    const options = { compression: 'none', blockSize: 150_000, fileInfo, metaBlocks };
    const source = countingSource(await writeHFile(entries, options));
    const file = await openHFile(source);
    source.reads.length = 0;
    assert.equal((await file.lookup(['key-000100x', 'key-003000x', 'key-004900x'])).size, 0);
    assert.equal(source.reads.length, 1, 'only the filter');
  });

  test('needs sorted keys, and accepts repeated ones', async () => {
    const file = await readHFileBytes(await writeHFile(entries.slice(0, 10)));
    await assert.rejects(file.lookup(['b', 'a']), isCode('INVALID_ARGUMENT'));
    await assert.rejects(collect(file.lookupPrefixes(['b', 'a'])), isCode('INVALID_ARGUMENT'));
    assert.deepEqual(asObjects(await file.lookup(['key-000001', 'key-000001'])), { 'key-000001': 'value 1' });
    assert.equal((await collect(file.lookupPrefixes(['key', 'key', 'key-0']))).length, 10);
    assert.equal((await file.lookup([])).size, 0);
  });

  test('returns values that survive changes of the source', async () => {
    const bytes = await writeHFile(entries, { compression: 'none' });
    const file = await readHFileBytes(bytes);
    const found = await file.lookup(['key-000007']);
    bytes.fill(0);
    assert.equal(decode(found.get('key-000007')), 'value 7');
  });
});

describe('writing HFiles', () => {
  test('uses several index levels for many blocks', async () => {
    const long = 'x'.repeat(1500);
    const entries = range(2000, (index) => (
      { key: `${String(index).padStart(6, '0')}${long}`, value: encode(`${index}`) }));
    for (const compression of ['none', 'gzip']) {
      const bytes = await writeHFile(entries, { compression, blockSize: 1 });
      assert.ok(Buffer.from(bytes).includes('IDXLEAF2') && Buffer.from(bytes).includes('IDXINTE2') === false);
      const file = await openHFile(countingSource(bytes));
      assert.equal((await collect(file.entries())).length, 2000);
      const keys = entries.filter((_, index) => index % 97 === 0).map(({ key }) => key);
      assert.deepEqual([...(await file.lookup(keys)).keys()], keys);
      assert.equal((await collect(file.lookupPrefixes(['00012', '0015']))).length, 110);
    }
  });

  test('sorts by UTF-8 bytes, not by UTF-16 units', async () => {
    const keys = ['Ａ', '🚲'];
    assert.ok(keys[0] > keys[1]);
    const entries = keys.map((key) => ({ key, value: encode(key) }));
    const file = await readHFileBytes(await writeHFile(entries));
    assert.deepEqual((await collect(file.entries())).map(([key]) => key), keys);
    await assert.rejects(writeHFile(entries.reverse()), isCode('INVALID_ARGUMENT'));
  });

  test('keeps records with equal keys together', async () => {
    const entries = range(300, (index) => ({ key: `key-${Math.floor(index / 60)}`, value: encode(`${index}`) }));
    const file = await readHFileBytes(await writeHFile(entries, { blockSize: 100 }));
    assert.deepEqual((await collect(file.entries())).map(([, value]) => value), range(300, String));
    assert.deepEqual(asObjects(await file.lookup(['key-2'])), { 'key-2': '120' });
    assert.equal((await collect(file.lookupPrefixes(['key-2']))).length, 60);
  });

  test('rejects impossible input', async () => {
    const value = encode('');
    await assert.rejects(writeHFile([{ key: 'b', value }, { key: 'a', value }]), isCode('INVALID_ARGUMENT'));
    await assert.rejects(writeHFile([{ key: 'x'.repeat(32_768), value }]), isCode('INVALID_ARGUMENT'));
    await assert.rejects(writeHFile([], { compression: 'zstd' }), isCode('INVALID_ARGUMENT'));
    await assert.rejects(writeHFile([], { blockSize: 0 }), isCode('INVALID_ARGUMENT'));
    const file = await readHFileBytes(await writeHFile([{ key: 'x'.repeat(32_767), value }]));
    assert.equal((await file.lookup(['x'.repeat(32_767)])).size, 1);
  });

  test('survives random round trips', async () => {
    const letters = ['a', 'b', '0', '/', 'é', '東', 'Ａ', '🚲', '\u0000'];
    const random = (limit) => Math.floor(Math.random() * limit);
    for (let round = 0; round < 60; round++) {
      const randomKey = () => range(1 + random(12), () => letters[random(letters.length)]).join('');
      const keys = new Set(range(random(600), randomKey));
      const entries = [...keys].sort(compareUtf8).map((key) => (
        { key, value: crypto.getRandomValues(new Uint8Array(random(50) === 0 ? 20_000 : random(40))) }));
      const options = {
        compression: random(2) ? 'gzip' : 'none',
        blockSize: random(3) ? 1 + random(3000) : undefined,
        fileInfo: new Map(range(random(20), (index) => [`info ${index}`, new Uint8Array(random(100))])),
        metaBlocks: new Map(range(random(20), (index) => (
          [`meta ${index}`, new Uint8Array(random(20_000)).fill(index)]))),
      };
      const file = await openHFile(countingSource(await writeHFile(entries, options)));
      const read = [];
      for await (const entry of file.entries()) {read.push(entry);}
      assert.deepEqual(read, entries);
      assert.deepEqual(await file.lookup(entries.map(({ key }) => key)),
        new Map(entries.map(({ key, value }) => [key, value])));
      const prefix = letters[random(letters.length)];
      assert.deepEqual((await collect(file.lookupPrefixes([prefix]))).map(([key]) => key),
        entries.map(({ key }) => key).filter((key) => key.startsWith(prefix)));
      for (const [name, value] of options.fileInfo) {assert.deepEqual(file.fileInfo.get(name), value);}
      for (const [name, value] of options.metaBlocks) {assert.deepEqual(await file.metaBlock(name), value);}
    }
  });
});

describe('damaged HFiles', () => {
  // These have checksums, from HBase or gzip. Nothing protects the values in uncompressed blocks without them.
  for (const [name, step] of [
    ['hudi-gzip', 3], ['hudi-without-checksum-space', 5], ['hbase-snappy', 5], ['hbase-lz4', 5], ['hbase-levels', 17],
  ]) {
    test(`${name} with any byte changed is corrupt or reads the same`, async () => {
      const bytes = await fixture(name);
      const expected = await readAll(bytes);
      const trailer = bytes.length - 4096;
      let failures = 0;
      const next = (offset) => offset + (offset < trailer ? step : offset < trailer + 150 ? 1 : 500);
      for (let offset = 0; offset < bytes.length; offset = next(offset)) {
        const damaged = bytes.slice();
        damaged[offset] ^= offset % 2 === 0 ? 1 : 0x80;
        try {
          if (await readAll(damaged) !== expected) {throw new Error('Nothing noticed the damage');}
        } catch (error) {
          if (!isCode('CORRUPT_DATA')(error) && !isCode('UNSUPPORTED_FEATURE')(error)) {
            throw new Error(`Damage at ${offset} of ${name}`, { cause: error });
          }
          failures++;
        }
      }
      assert.ok(failures > trailer / step / 2, `${failures} failures`);
    });
  }

  test('without checksums never crash', async () => {
    for (const name of ['hudi-none', 'zstd']) {
      const bytes = await fixture(name);
      for (let offset = 0; offset < bytes.length - 3900; offset += 5) {
        const damaged = bytes.slice();
        damaged[offset] ^= offset % 2 === 0 ? 0xff : 0x80;
        await readAll(damaged).catch((error) => {
          if (!(error instanceof HudiError)) {throw new Error(`Damage at ${offset} of ${name}`, { cause: error });}
        });
      }
    }
  });

  test('that are cut short are corrupt', async () => {
    for (const name of ['hudi-none', 'hudi-gzip', 'hbase-levels']) {
      const bytes = await fixture(name);
      for (let length = 0; length < bytes.length; length += 61) {
        await assert.rejects(readAll(bytes.subarray(0, length)), isCode('CORRUPT_DATA'), `${name} cut to ${length}`);
      }
      await assert.rejects(readAll(bytes.subarray(1)), isCode('CORRUPT_DATA'));
    }
  });

  test('from a source that returns too little are corrupt', async () => {
    const entries = range(3000, (index) => ({ key: String(index).padStart(5, '0'), value: new Uint8Array(100) }));
    const bytes = await writeHFile(entries, { compression: 'none' });
    const read = async (start, end) => bytes.slice(start, start === 0 ? end - 1 : end);
    const file = await openHFile({ size: bytes.length, read });
    await assert.rejects(collect(file.entries()), isCode('CORRUPT_DATA'));
    await assert.rejects(openHFile({ size: bytes.length, read: async () => new Uint8Array() }), isCode('CORRUPT_DATA'));
  });

  test('of other versions and codecs are unsupported', async () => {
    const bytes = await fixture('hudi-none');
    const older = bytes.slice();
    older[older.length - 1] = 2;
    await assert.rejects(readHFileBytes(older), isCode('UNSUPPORTED_FEATURE'));
    for (const [id, name] of [[0, 'LZO'], [5, 'BZIP2']]) {
      const other = bytes.slice();
      const codecField = Buffer.from(other).indexOf('HoodieHBaseKVComparator') + 'HoodieHBaseKVComparator'.length;
      assert.deepEqual([...other.subarray(codecField, codecField + 2)], [12 * 8, 2]);
      other[codecField + 1] = id;
      await assert.rejects(readHFileBytes(other), isCode('UNSUPPORTED_FEATURE'));
      await assert.rejects(readHFileBytes(other), new RegExp(name));
    }
  });
});

describe('compareUtf8', () => {
  test('sorts as Buffer.compare does', () => {
    const units = [
      '', 'a', 'b', 'é', '\u07ff', '\u0800', '\ud7ff', '\ue000', '\ufffd', '\uffff', '🚲', '\u{10ffff}', '\ud800', '\udc00',
    ];
    const texts = units.flatMap((first) => units.flatMap((second) => [`${first}${second}`, `x${first}y${second}`]));
    for (const a of texts) {
      for (const b of texts) {
        const expected = Buffer.compare(Buffer.from(a), Buffer.from(b));
        assert.equal(Math.sign(compareUtf8(a, b)), expected, JSON.stringify([a, b]));
      }
    }
  });
});
