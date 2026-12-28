import assert from 'node:assert/strict';
import { test } from 'node:test';
import { MemoryStorage } from '../dist/memory-storage.js';
import { valueReader } from '../dist/row-values.js';

test('MemoryStorage pins the supplied byte range for the lifetime of each version', async () => {
  const input = Buffer.from('_one_').subarray(1, 4);
  const storage = new MemoryStorage('memory:/versions', [['file', input]]);
  const check = async (key, expected) => {
    const { contents, version } = await storage.readVersioned(key);
    input.fill(0);
    assert.equal(Buffer.from(contents).toString(), expected);
    contents.fill(1);
    (await storage.read(key)).fill(2);
    (await storage.read(key, { start: 1, end: 2 })).fill(3);
    assert.deepEqual(await storage.readVersioned(key), { contents: new TextEncoder().encode(expected), version });
    return version;
  };
  const first = await check('file', 'one');
  input.write('two');
  assert.ok(await storage.create('other', input));
  await check('other', 'two');
  input.write('new');
  await storage.replace('file', input);
  const second = await check('file', 'new');
  assert.notEqual(first, second);
  input.write('end');
  assert.equal(await storage.replaceVersion('file', input, first), undefined);
  const last = await storage.replaceVersion('file', input, second);
  assert.notEqual(last, second);
  assert.equal(await check('file', 'end'), last);
});

test('a vector starts at the first byte of its view and owns its values', () => {
  for (const [element, expected] of [
    ['float', Float32Array.of(5.5, -6.25)],
    ['double', Float64Array.of(-0.125, 2.75)],
    ['int8', Int8Array.of(-128, 127)],
  ]) {
    const buffer = Buffer.alloc(expected.byteLength + 7, 0);
    const bytes = buffer.subarray(5, 5 + expected.byteLength);
    bytes.set(new Uint8Array(expected.buffer));
    const read = valueReader({ type: 'vector', dimension: 2, element });
    const vector = read(bytes);
    assert.deepEqual(vector, expected);
    buffer.fill(0);
    assert.deepEqual(vector, expected);
    assert.equal(vector.buffer.byteLength, expected.byteLength);
  }
});
