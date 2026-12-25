import assert from 'node:assert/strict';
import { describe, test } from 'node:test';
import { compileRecordDecoder } from '../dist/avro-binary.js';
import { readHFileBytes } from '../dist/hfile.js';
import { blockSchema, decodeAvroRows, decodeDeletes, Header, readLogBlocks } from '../dist/log-format.js';
import { encodeDataBlocks, encodeDeleteBlock, encodeKeyedBlock, encodeLogBlock, encodeRollbackBlock, joinBlocks } from '../dist/log-write.js';
import { bytesSource } from '../dist/parquet-read.js';
import { decodePositions } from '../dist/roaring-bitmap.js';
import { printAvroSchema } from '../dist/schema.js';

const collect = async (bytes) => {
  const blocks = [];
  for await (const block of readLogBlocks(bytesSource(bytes))) {blocks.push(block);}
  return blocks;
};

const schema = { type: 'struct', fields: [
  { name: 'id', type: 'string', nullable: false }, { name: 'n', type: 'long', nullable: true }, { name: 'tags', type: { type: 'array', element: 'string', elementNullable: true }, nullable: true },
] };
const text = printAvroSchema(schema, 'hoodie.t.t_record');
const rows = [['a', 1n, ['x', null]], ['b', null, null], ['c', -5n, []], ['ü', 2n ** 62n, ['y']]];
const columns = schema.fields.map((_, column) => rows.map((row) => row[column]));

describe('log blocks', () => {
  test('data blocks hold the chosen rows, in the given order', async () => {
    const [bytes] = encodeDataBlocks('avro', '20260101000000000', schema, text, columns, [2, 0, 3]);
    const [block, ...more] = await collect(bytes);
    assert.equal(more.length, 0);
    assert.equal(block.kind, 'avro');
    assert.deepEqual([...block.header], [[Header.instantTime, '20260101000000000'], [Header.schema, text]]);
    const stored = blockSchema(block);
    assert.deepEqual(decodeAvroRows(await block.content(), compileRecordDecoder(stored, stored.fields)), [rows[2], rows[0], rows[3]]);
  });

  test('positions go into the header with the instant of their base file', async () => {
    const [bytes] = encodeDataBlocks('avro', '2', schema, text, columns, [0, 1, 2], { baseInstant: '1', positions: [4, 90_000, 5_000_000_000] });
    const [{ header }] = await collect(bytes);
    assert.equal(header.get(Header.positionsBaseInstant), '1');
    assert.deepEqual([...decodePositions(header.get(Header.recordPositions))], [4, 90_000, 5_000_000_000]);
  });

  const deletes = async (entries, types) => {
    const [block] = await collect(encodeDeleteBlock('3', entries, types));
    assert.equal(block.kind, 'delete');
    return decodeDeletes(await block.content());
  };

  test('deletes without an ordering value always apply', async () => {
    assert.deepEqual(await deletes([{ key: 'a', partition: '' }, { key: 'b', partition: 'p=1' }]), [
      { key: 'a', partition: '', ordering: { type: 'int', value: 0 } }, { key: 'b', partition: 'p=1', ordering: { type: 'int', value: 0 } },
    ]);
    assert.deepEqual(await deletes([]), []);
  });

  for (const [type, value, stored] of [
    ['int', -3, { type: 'int', value: -3 }], ['long', 2n ** 60n, { type: 'long', value: 2n ** 60n }], ['float', 0.5, { type: 'float', value: 0.5 }],
    ['double', 0.1, { type: 'double', value: 0.1 }], ['string', 'é', { type: 'string', value: 'é' }], ['boolean', true, { type: 'boolean', value: true }],
    ['date', 19_000, { type: 'date', value: 19_000 }], ['timestamp', 5n, { type: 'timestamp', value: 5n }], ['timestamp_ntz', 5n, { type: 'long', value: 5n }],
    [{ type: 'decimal', precision: 10, scale: 2 }, -150n, { type: 'decimal', value: -150n * 10n ** 13n }],
  ]) {
    test(`deletes keep an ordering value of the type ${typeof type === 'string' ? type : type.type}`, async () => {
      const [{ ordering }] = await deletes([{ key: 'a', partition: 'p', ordering: value }], [type]);
      assert.deepEqual(ordering, stored);
    });
  }

  test('deletes keep several ordering values', async () => {
    const [{ ordering }] = await deletes([{ key: 'a', partition: 'p', ordering: [7n, null, 'z'] }], ['long', 'int', 'string']);
    assert.deepEqual(ordering, { type: 'array', value: [{ type: 'long', value: 7n }, undefined, { type: 'string', value: 'z' }] });
  });

  test('a rollback block names its target', async () => {
    const [{ kind, header }] = await collect(encodeRollbackBlock('5', '4'));
    assert.equal(kind, 'command');
    assert.deepEqual([...header], [[Header.instantTime, '5'], [Header.targetInstantTime, '4'], [Header.commandType, '0']]);
  });

  test('keyed blocks are sorted HFiles', async () => {
    const value = (text_) => new TextEncoder().encode(text_);
    const [block] = await collect(await encodeKeyedBlock('6', '"string"', new Map([['b', value('2')], ['a', value('1')]]), 'gzip'));
    assert.equal(block.kind, 'hfile');
    const file = await readHFileBytes(await block.content());
    const entries = [];
    for await (const { key, value: found } of file.entries()) {entries.push([key, new TextDecoder().decode(found)]);}
    assert.deepEqual(entries, [['a', '1'], ['b', '2']]);
  });

  test('a file cut short ends in a corrupt block', async () => {
    const whole = joinBlocks([encodeRollbackBlock('5', '4'), encodeLogBlock('command', new Map([[0, '6']]), new Uint8Array(300))]);
    assert.deepEqual((await collect(whole)).map(({ kind }) => kind), ['command', 'command']);
    for (let length = whole.length - 1; length > whole.length - 320; length -= 7) {
      assert.deepEqual((await collect(whole.slice(0, length))).map(({ kind }) => kind), ['command', 'corrupt']);
    }
  });
});
