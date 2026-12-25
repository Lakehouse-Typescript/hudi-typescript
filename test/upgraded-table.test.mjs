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
