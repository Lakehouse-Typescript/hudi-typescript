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

test('folders of a custom key generator whose column types the table leaves out', async () => {
  const storage = new MemoryStorage();
  const made = await createTable(storage, s.struct({ id: s.string(), city: s.string(), at: s.string() }), {
    name: 'trips', recordKey: 'id', partitionBy: ['city:SIMPLE', 'at:TIMESTAMP'],
    'hoodie.keygen.timebased.timestamp.type': 'DATE_STRING', 'hoodie.keygen.timebased.timezone': 'UTC',
    'hoodie.keygen.timebased.input.dateformat': "yyyy-MM-dd'T'HH:mm:ss", 'hoodie.keygen.timebased.output.dateformat': 'yyyy-MM-dd',
  });
  const [first, second, third] = [['1', '2025-03-01T08:00:00'], ['2', '2025-03-02T09:15:00'], ['3', '2025-03-03T10:30:00']].map(([id, at]) => ({ id, city: 'x', at }));
  const typed = await made.append([first, second]);
  assert.deepEqual(await typed.read({ where: { column: 'at', op: 'eq', value: second.at } }), [second]);

  // Version 6 stores the names alone.
  const properties = decodeUtf8(await storage.read('.hoodie/hoodie.properties')).replace(/(?<=^hoodie\.table\.partition\.fields=).*$/mu, 'city,at');
  await storage.replace('.hoodie/hoodie.properties', encodeUtf8(properties));
  const table = await openTable(storage);
  assert.deepEqual(table.partitionBy, ['city', 'at']);
  assert.deepEqual(await table.read({ where: { column: 'at', op: 'eq', value: second.at } }), [second]);
  assert.deepEqual(await table.read({ where: `at <= '${first.at}'` }), [first]);
  assert.deepEqual(await table.get('2'), second);

  await assert.rejects(table.get({ id: '2', city: 'x', at: second.at }), { code: 'INVALID_ARGUMENT', message: /partitionpath\.field, for example to city:SIMPLE,at:SIMPLE, with TIMESTAMP/u });
  await assert.rejects(table.upsert([third]), { code: 'INVALID_ARGUMENT' });
  assert.equal((await (await openTable(storage)).read()).length, 2);
  const told = await openTable(storage, { 'hoodie.datasource.write.partitionpath.field': 'city:simple,at:timestamp' });
  assert.deepEqual(await told.get({ id: '2', city: 'x', at: second.at }), second);
  await told.upsert([third, { ...second, at: '2025-03-02T23:00:00' }]);
  assert.deepEqual([...new Set(storage.keys().filter((key) => key.endsWith('.parquet')).map((key) => key.slice(0, key.lastIndexOf('/'))))].sort(),
    ['x/2025-03-01', 'x/2025-03-02', 'x/2025-03-03']);
  assert.deepEqual((await (await openTable(storage)).read({ columns: ['id', 'at'] })).sort((left, right) => left.id < right.id ? -1 : 1),
    [{ id: '1', at: first.at }, { id: '2', at: '2025-03-02T23:00:00' }, { id: '3', at: third.at }]);
});
