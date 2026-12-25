import assert from 'node:assert/strict';
import { test } from 'node:test';
import { MemoryStorage } from '../dist/memory-storage.js';
import { MetadataTable } from '../dist/metadata-table.js';
import { s } from '../dist/schema-builder.js';
import { createTable, openTable } from '../dist/table.js';
import { decodeUtf8, encodeUtf8 } from '../dist/text.js';

const schema = s.struct({ id: s.string(), city: s.string(), fare: s.double(), ts: s.long() });

test('statistics keep the form they had before Hudi upgraded the table', async () => {
  const storage = new MemoryStorage();
  const options = { name: 'trips', recordKey: 'id', partitionBy: 'city', orderingFields: 'ts' };
  const old = await createTable(storage, schema, { ...options, tableVersion: 8 });
  await old.append([{ id: '1', city: 'x', fare: 1.5, ts: 1n }]);
  const properties = decodeUtf8(await storage.read('.hoodie/hoodie.properties'));
  await storage.replace('.hoodie/hoodie.properties', encodeUtf8(properties.replace('hoodie.table.version=8', 'hoodie.table.version=9')));

  const upgraded = await openTable(storage);
  assert.equal(upgraded.tableVersion, 9);
  const table = await upgraded.upsert([{ id: '2', city: 'x', fare: 2.5, ts: 1n }]);
  const { snapshot } = table._state;
  const metadata = await MetadataTable.open(snapshot.timeline);
  const files = await snapshot.files();
  const known = [...(await metadata.columnStats(files, ['fare', 'id'])).values()].flatMap((columns) => [...columns.values()]);
  assert.ok(known.length >= 2);
  // Hudi cannot put statistics of the two forms together.
  assert.deepEqual(known.filter(({ valueType }) => valueType), []);
  const [partition] = (await metadata.partitionStats(['x'], ['fare'])).values();
  assert.equal(partition.get('fare').valueType, undefined);
  assert.deepEqual((await table.read({ columns: ['id'], where: 'fare > 2' })), [{ id: '2' }]);
});

test('tables before version 6 are read from their files alone', async () => {
  const source = new MemoryStorage();
  const made = await createTable(source, schema, { name: 'trips', recordKey: 'id', options: { 'hoodie.metadata.enable': 'false' } });
  await made.append([{ id: '1', city: 'x', fare: 1.5, ts: 1n }]);
  const { name: file, size } = (await source.list('')).find(({ name }) => name.endsWith('.parquet'));
  const [fileId, writeToken, last] = file.split('_');
  const time = last.replace('.parquet', '');

  const old = new MemoryStorage();
  await old.create(file, await source.read(file));
  await old.create('.hoodie/hoodie.properties', encodeUtf8([
    'hoodie.table.name=trips', 'hoodie.table.type=COPY_ON_WRITE', 'hoodie.table.version=5', 'hoodie.timeline.layout.version=1',
    'hoodie.table.recordkey.fields=id', 'hoodie.table.metadata.partitions=files',
  ].join('\n')));
  await old.create(`.hoodie/${time}.commit.requested`, new Uint8Array());
  await old.create(`.hoodie/${time}.inflight`, new Uint8Array());
  await old.create(`.hoodie/${time}.commit`, encodeUtf8(JSON.stringify({
    partitionToWriteStats: { '': [{ fileId, path: file, prevCommit: 'null', numWrites: 1, numInserts: 1, partitionPath: '', fileSizeInBytes: size, writeToken }] },
    compacted: false, extraMetadata: {}, operationType: 'INSERT',
  })));
  // The metadata table is there, with contents that nothing here can read.
  await old.create('.hoodie/metadata/.hoodie/hoodie.properties', encodeUtf8('hoodie.table.name=trips_metadata\nhoodie.table.type=MERGE_ON_READ\nhoodie.table.version=5\n'));
  await old.create('.hoodie/metadata/files/.files-0000_00000000000000.log.1_0-0-0', encodeUtf8('unknown'));

  const table = await openTable(old);
  assert.equal(table.tableVersion, 5);
  assert.deepEqual(await table.read({ where: 'fare > 1' }), [{ id: '1', city: 'x', fare: 1.5, ts: 1n }]);
});
