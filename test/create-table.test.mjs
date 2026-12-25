import assert from 'node:assert/strict';
import { describe, test } from 'node:test';
import { writeNewTable } from '../dist/create-table.js';
import { MemoryStorage } from '../dist/memory-storage.js';
import { parseProperties } from '../dist/properties.js';
import { s } from '../dist/schema-builder.js';
import { openTable } from '../dist/table.js';

const schema = s.struct({ id: s.string(), city: s.string(), fare: s.double(), ts: s.long() });

async function create(options = {}, storage = new MemoryStorage()) {
  await writeNewTable(storage, schema, { name: 'trips', recordKey: 'id', ...options });
  return { storage, properties: parseProperties(await storage.read('.hoodie/hoodie.properties')) };
}

describe('a new table', () => {
  test('is empty and knows its schema', async () => {
    const { storage } = await create({ type: 'merge-on-read', partitionBy: 'city', orderingFields: 'ts' });
    const table = await openTable(storage);
    assert.deepEqual(await table.read(), []);
    assert.deepEqual(table.schema.fields.map(({ name }) => name), ['id', 'city', 'fare', 'ts']);
    assert.equal(table.type, 'merge-on-read');
    assert.deepEqual([table.recordKey, table.partitionBy, table.orderingFields], [['id'], ['city'], ['ts']]);
    assert.equal(table.tableVersion, 9);
    assert.equal(table.instant, undefined);
  });

  test('has the settings that Hudi writes', async () => {
    const { properties } = await create({ partitionBy: 'city', orderingFields: 'ts', recordIndex: true });
    assert.equal(properties.get('hoodie.record.merge.mode'), 'EVENT_TIME_ORDERING');
    assert.equal(properties.get('hoodie.table.keygenerator.type'), 'SIMPLE');
    assert.equal(properties.get('hoodie.table.metadata.partitions'), 'column_stats,files,partition_stats,record_index');
    assert.equal(properties.get('hoodie.compaction.payload.class'), undefined);
    const older = (await create({ tableVersion: 8, orderingFields: 'ts' })).properties;
    assert.equal(older.get('hoodie.compaction.payload.class'), 'org.apache.hudi.common.model.DefaultHoodieRecordPayload');
    assert.equal(older.get('hoodie.table.precombine.field'), 'ts');
    assert.equal(older.get('hoodie.table.metadata.partitions'), 'column_stats,files');
  });

  test('keeps the settings of the table, and leaves those of a writer out', async () => {
    const { properties } = await create({
      'hoodie.table.cdc.enabled': true, 'hoodie.index.type': 'BUCKET', 'hoodie.bucket.index.num.buckets': 4, 'hoodie.parquet.max.file.size': 1000,
    });
    assert.equal(properties.get('hoodie.table.cdc.enabled'), 'true');
    assert.equal(properties.get('hoodie.bucket.index.num.buckets'), '4');
    assert.equal(properties.has('hoodie.parquet.max.file.size'), false);
  });

  test('takes the columns from settings with the names that Spark uses', async () => {
    const { properties } = await create({
      recordKey: undefined, 'hoodie.datasource.write.recordkey.field': 'id,ts', 'hoodie.datasource.write.partitionpath.field': 'city',
      'hoodie.datasource.write.precombine.field': 'ts', 'hoodie.datasource.write.table.type': 'MERGE_ON_READ',
    });
    assert.equal(properties.get('hoodie.table.recordkey.fields'), 'id,ts');
    assert.equal(properties.get('hoodie.table.keygenerator.type'), 'COMPLEX');
    assert.equal(properties.get('hoodie.table.type'), 'MERGE_ON_READ');
  });

  test('works without a metadata table', async () => {
    const { storage, properties } = await create({ 'hoodie.metadata.enable': false });
    assert.equal(properties.get('hoodie.table.metadata.partitions'), '');
    assert.deepEqual(await storage.list('.hoodie/metadata'), []);
    assert.deepEqual(await (await openTable(storage)).read(), []);
  });

  test('is made once', async () => {
    const storage = new MemoryStorage();
    const results = await Promise.allSettled(Array.from({ length: 4 }, () => create({}, storage)));
    assert.equal(results.filter(({ status }) => status === 'fulfilled').length, 1);
    for (const { reason } of results) {if (reason) {assert.equal(reason.code, 'TABLE_ALREADY_EXISTS');}}
  });

  test('replaces what an interrupted attempt left, but not a table that lost its settings', async () => {
    const { storage } = await create();
    await storage.remove('.hoodie/hoodie.properties');
    await create({}, storage);
    await storage.remove('.hoodie/hoodie.properties');
    await storage.create('.hoodie/timeline/20250101000000000.commit.requested', new Uint8Array());
    await assert.rejects(create({}, storage), { code: 'INVALID_OPERATION' });
  });

  for (const [what, options, message] of [
    ['a key column that is not there', { recordKey: 'nope' }, /recordKey names the column "nope"/u],
    ['a partition column that is not there', { partitionBy: 'nope' }, /partitionBy names the column "nope"/u],
    ['ordering without a key', { recordKey: [], orderingFields: 'ts' }, /need a recordKey/u],
    ['a record index without a metadata table', { recordIndex: true, 'hoodie.metadata.enable': false }, /needs the metadata table/u],
    ['an unknown type', { type: 'mor' }, /copy-on-write or merge-on-read/u],
    ['an old version', { tableVersion: 6 }, /version 8 or 9/u],
    ['both ways to merge', { orderingFields: 'ts', merge: (_, newer) => newer }, /either with a merge function or by orderingFields/u],
  ]) {
    test(`refuses ${what}`, async () => {await assert.rejects(create(options), { code: 'INVALID_ARGUMENT', message });});
  }
});
