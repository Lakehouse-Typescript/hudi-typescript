import assert from 'node:assert/strict';
import { describe, test } from 'node:test';

export const bytes = (text) => new TextEncoder().encode(text);
export const text = (contents) => new TextDecoder().decode(contents);
export const hasCode = (code) => (error) => {
  assert.equal(error.code, code, error.stack);
  return true;
};

export const ODD_NAMES = [
  'a b', 'city=paris', 'city=a%2Fb', 'a+b', 'a#b', 'a?b', 'a&b', 'a%b', "a'b", 'a"b', 'a<b>', 'ä ö ü', '東京', '🚲',
  'a:b', 'a,b;c', 'a@b', '$a', '(a)', '[a]', '~a', 'a!*b', 'a%20b', '__HIVE_DEFAULT_PARTITION__',
];

const byName = (a, b) => (a.name < b.name ? -1 : 1);
const names = (entries) => entries.map(({ name, directory }) => (directory ? `${name}/` : name)).sort();

/** Checks that hold for every storage. `open(files)` returns a storage that holds these files. */
export function readingContract(label, open) {
  const withStorage = (files, check) => async () => {
    const { storage, close } = await open(Object.entries(files).map(([key, value]) => [key, bytes(value)]));
    try {
      await check(storage);
    } finally {
      await close?.();
    }
  };

  describe(`${label}: reading`, () => {
    test('lists files and folders of one level with their sizes', withStorage({
      '.hoodie/hoodie.properties': 'p', 'city=paris/a.parquet': '123', 'city=paris/day=1/b.parquet': '12',
      'city=paris/day=2/c.parquet': '1', 'city=parish/d.parquet': '1', 'top.txt': '1234',
    }, async (storage) => {
      assert.deepEqual(names(await storage.list('')), ['.hoodie/', 'city=paris/', 'city=parish/', 'top.txt']);
      const entries = [...await storage.list('city=paris')].sort(byName);
      assert.deepEqual(entries.map(({ name, directory, size }) => ({ name, directory, size })), [
        { name: 'a.parquet', directory: false, size: 3 },
        { name: 'day=1', directory: true, size: 0 },
        { name: 'day=2', directory: true, size: 0 },
      ]);
      const { modifiedAt } = entries[0];
      assert.ok(modifiedAt === undefined || (Number.isFinite(modifiedAt) && modifiedAt > 1.6e12));
      assert.deepEqual(names(await storage.list('city=paris/day=1')), ['b.parquet']);
      assert.deepEqual(await storage.list('city'), []);
      assert.deepEqual(await storage.list('missing/folder'), []);
    }));

    const many = Object.fromEntries(Array.from({ length: 40 }, (_, index) => [
      index % 4 ? `many/file-${index}` : `many/folder-${index}/file`, String(index)]));
    test('lists more than one page', withStorage(many, async (storage) => {
      const expected = Object.keys(many).map((key) => key.slice(5).replace(/\/file$/, '/')).sort();
      assert.deepEqual(names(await storage.list('many')), expected);
    }));

    test('reads whole files and ranges', withStorage({ 'dir/file': '0123456789', empty: '' }, async (storage) => {
      const read = async (...range) => text(await storage.read('dir/file', { start: range[0], end: range[1] }));
      const whole = await storage.read('dir/file');
      assert.ok(whole instanceof Uint8Array);
      assert.equal(text(whole), '0123456789');
      assert.equal(await read(0, 1), '0');
      assert.equal(await read(3, 7), '3456');
      assert.equal(await read(0, 10), '0123456789');
      assert.equal(await read(8, 100), '89');
      assert.equal(await read(4, Infinity), '456789');
      assert.equal(await read(10, 20), '');
      assert.equal(await read(50, 60), '');
      assert.equal(await read(5, 5), '');
      assert.equal((await storage.read('empty')).length, 0);
      assert.equal((await storage.read('empty', { start: 0, end: 10 })).length, 0);
      const { size } = await storage.stat('dir/file');
      assert.equal(size, 10);
      assert.equal((await storage.stat('empty')).size, 0);
    }));

    test('reports missing files', withStorage({ 'dir/file': '1' }, async (storage) => {
      for (const key of ['missing', 'dir', 'dir/file2', 'other/file']) {
        await assert.rejects(storage.read(key), hasCode('FILE_NOT_FOUND'));
        await assert.rejects(storage.read(key, { start: 0, end: 4 }), hasCode('FILE_NOT_FOUND'));
        assert.equal(await storage.stat(key), undefined);
      }
      await assert.rejects(storage.read('missing', { start: 4, end: 4 }), hasCode('FILE_NOT_FOUND'));
    }));

    test('keeps every character of a name', withStorage(Object.fromEntries(ODD_NAMES.flatMap((name) => [
      [`odd/${name}/${name}`, `in ${name}`], [`flat/${name}`, name]])), async (storage) => {
      assert.deepEqual(names(await storage.list('odd')), ODD_NAMES.map((name) => `${name}/`).sort());
      assert.deepEqual(names(await storage.list('flat')), [...ODD_NAMES].sort());
      for (const name of ODD_NAMES) {
        assert.deepEqual(names(await storage.list(`odd/${name}`)), [name]);
        assert.equal(text(await storage.read(`odd/${name}/${name}`)), `in ${name}`);
        assert.equal((await storage.stat(`flat/${name}`)).size, bytes(name).length);
      }
    }));
  });
}

/** Checks for every storage that writes. `open()` returns an empty one. */
export function writingContract(label, open) {
  const withStorage = (check) => async () => {
    const { storage, close } = await open();
    try {
      await check(storage);
    } finally {
      await close?.();
    }
  };
  const readText = async (storage, key) => text(await storage.read(key));

  describe(`${label}: writing`, () => {
    test('creates a file only once', withStorage(async (storage) => {
      assert.equal(await storage.create('dir/file', bytes('first')), true);
      assert.equal(await storage.create('dir/file', bytes('second')), false);
      assert.equal(await storage.create('dir/file', bytes('first')), false);
      assert.equal(await readText(storage, 'dir/file'), 'first');
      assert.equal(await storage.create('dir/empty', new Uint8Array()), true);
      assert.equal(await storage.create('dir/empty', new Uint8Array()), false);
      assert.equal((await storage.stat('dir/empty')).size, 0);
    }));

    test('replaces and removes files', withStorage(async (storage) => {
      await storage.replace('dir/file', bytes('one'));
      await storage.replace('dir/file', bytes('two!'));
      assert.equal(await readText(storage, 'dir/file'), 'two!');
      await storage.remove('dir/file');
      await storage.remove('dir/file');
      await storage.remove('never/there');
      assert.equal(await storage.stat('dir/file'), undefined);
      assert.equal(await storage.create('dir/file', bytes('again')), true);
    }));

    test('writes a part of a larger buffer and a big file', withStorage(async (storage) => {
      const big = Uint8Array.from({ length: 3 << 20 }, (_, index) => index * 31 % 251);
      await storage.create('part', big.subarray(1000, 2000));
      await storage.create('big', big);
      assert.deepEqual(await storage.read('part'), big.slice(1000, 2000));
      assert.ok(Buffer.from(await storage.read('big')).equals(big));
      assert.deepEqual(await storage.read('big', { start: 2_000_000, end: 2_000_100 }), big.slice(2_000_000, 2_000_100));
    }));

    test('lets one of twenty writers create a file', withStorage(async (storage) => {
      // Requested instants are empty, so equal contents must not make two writers believe they won.
      for (const contents of [(index) => bytes(`writer ${index}`), () => new Uint8Array(), () => bytes('same')]) {
        const key = `race/${contents(0).length}`;
        const won = await Promise.all(Array.from({ length: 20 }, (_, index) => storage.create(key, contents(index))));
        assert.equal(won.filter(Boolean).length, 1);
        assert.equal(await readText(storage, key), text(contents(won.indexOf(true))));
      }
    }));

    test('replaces only the expected version', withStorage(async (storage) => {
      assert.equal(await storage.readVersioned('lock'), undefined);
      assert.equal(await storage.replaceVersion('lock', bytes('x'), '"0123456789"'), undefined);
      assert.equal(await storage.stat('lock'), undefined);
      const first = await storage.replaceVersion('lock', bytes('1'), undefined);
      assert.equal(typeof first, 'string');
      assert.equal(await storage.replaceVersion('lock', bytes('x'), undefined), undefined);
      const read = await storage.readVersioned('lock');
      assert.deepEqual([text(read.contents), read.version], ['1', first]);
      const second = await storage.replaceVersion('lock', bytes('2'), first);
      assert.notEqual(second, first);
      assert.equal(await storage.replaceVersion('lock', bytes('x'), first), undefined);
      assert.equal(await readText(storage, 'lock'), '2');
      await storage.replace('lock', bytes('3'));
      assert.equal(await storage.replaceVersion('lock', bytes('x'), second), undefined);
      assert.equal(await readText(storage, 'lock'), '3');
    }));

    test('lets one of twenty writers replace a version', withStorage(async (storage) => {
      let version;
      for (let round = 0; round < 3; round++) {
        const expected = version;
        const written = await Promise.all(Array.from({ length: 20 }, (_, index) => (
          storage.replaceVersion('lock', bytes(`round ${round} writer ${index}`), expected))));
        assert.equal(written.filter((tag) => tag !== undefined).length, 1);
        const winner = written.findIndex((tag) => tag !== undefined);
        version = written[winner];
        const { contents, version: stored } = await storage.readVersioned('lock');
        assert.deepEqual([text(contents), stored], [`round ${round} writer ${winner}`, version]);
      }
    }));

    test('removes a folder and nothing next to it', withStorage(async (storage) => {
      const inside = ['p/a', 'p/b', 'p/deep/c', 'p/deep/er/d', ...Array.from({ length: 12 }, (_, index) => `p/many/${index}`)];
      const outside = ['p2/a', 'p-1/a', 'q', 'o/p/a', 'pp'];
      for (const key of [...inside, ...outside]) {await storage.create(key, bytes(key));}
      await storage.removeDirectory('p');
      for (const key of inside) {assert.equal(await storage.stat(key), undefined, key);}
      for (const key of outside) {assert.equal(await readText(storage, key), key);}
      assert.deepEqual(await storage.list('p'), []);
      assert.ok(!names(await storage.list('')).includes('p/'));
      await storage.removeDirectory('p');
      await storage.removeDirectory('never/there');
      // Emptying the whole table by accident is not possible.
      await Promise.resolve(storage.removeDirectory('')).catch(hasCode('INVALID_ARGUMENT'));
      assert.equal(await readText(storage, 'q'), 'q');
    }));

    test('removes many files', withStorage(async (storage) => {
      const keys = [...ODD_NAMES.map((name) => `x/${name}`), 'x/kept'];
      for (const key of keys) {await storage.create(key, bytes('1'));}
      if (!storage.removeMany) {return;}
      await storage.removeMany([]);
      await storage.removeMany([...keys.slice(0, -1), 'x/never there']);
      assert.deepEqual(names(await storage.list('x')), ['kept']);
    }));

    test('refuses keys outside the table', withStorage(async (storage) => {
      for (const key of ['../other', '/absolute', 'a/../../b', './a']) {
        await assert.rejects(async () => {await storage.create(key, bytes('1'));}, hasCode('INVALID_ARGUMENT'));
      }
    }));
  });
}
