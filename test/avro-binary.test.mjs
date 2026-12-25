import assert from 'node:assert/strict';
import { test } from 'node:test';
import { BinaryWriter } from '../dist/avro-binary.js';

test('a writer keeps every byte when its buffer grows', () => {
  const writes = {
    byte: [(writer) => writer.byte(7), [7]], int: [(writer) => writer.int(1531), [0xf6, 0x17]], long: [(writer) => writer.long(1n << 60n), undefined],
    int32: [(writer) => writer.int32(0x01020304), [1, 2, 3, 4]], int64: [(writer) => writer.int64(0x0102030405060708n), [1, 2, 3, 4, 5, 6, 7, 8]],
    float: [(writer) => writer.float(1.5), undefined], double: [(writer) => writer.double(Math.PI), undefined],
    string: [(writer) => writer.string('grün'), undefined], raw: [(writer) => writer.raw(new Uint8Array([9, 8, 7])), [9, 8, 7]],
  };
  for (const [name, [write, expected]] of Object.entries(writes)) {
    const roomy = new BinaryWriter(1024);
    write(roomy);
    const whole = [...roomy.finish()];
    if (expected) {assert.deepEqual(whole, expected, name);}
    for (let capacity = 1; capacity <= 12; capacity++) {
      const tight = new BinaryWriter(capacity);
      for (let count = 0; count < 5; count++) {write(tight);}
      assert.deepEqual([...tight.finish()], Array.from({ length: 5 }, () => whole).flat(), `${name} with a buffer of ${capacity}`);
    }
  }
});
