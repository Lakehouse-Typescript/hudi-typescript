import assert from 'node:assert/strict';
import { test } from 'node:test';
import { variantScalar } from 'parquet-typescript/internal';
import { createTable, MemoryStorage, openTable, s } from '../dist/index.js';
import { capture } from '../dist/write-inputs.js';

const schema = s.struct({ id: s.string(), tenant: s.string(), n: s.integer() });
const rows = ['A', 'B', 'C'].map((tenant, n) => ({ id: tenant, tenant, n }));
const tenants = async table => (await table.read()).map(row => row.tenant).sort();
const shared = n => new Uint8Array(new SharedArrayBuffer(4), 1, 1).fill(n);

test('an input view keeps only its visible bytes, even inside a map or a vector', () => {
  const source = Buffer.alloc(1024 * 1024, 123).subarray(5, 6);
  const vector = new Float32Array(new SharedArrayBuffer(128), 32, 2).fill(1);
  const result = capture({ fields: new Map([['one', [source]]]), vector });
  source.fill(0);
  vector.fill(0);
  const [copied] = result.fields.get('one');
  assert.equal(copied.buffer.byteLength, 1);
  assert.deepEqual(copied, Uint8Array.of(123));
  assert.equal(result.vector.buffer.byteLength, 8);
  assert.deepEqual(result.vector, Float32Array.of(1, 1));
});

test('a write publishes the same checkpoint it validates', async () => {
  const table = await createTable(new MemoryStorage(), schema, { recordKey: 'id' });
  let reads = 0;
  const written = await table.append(rows, { metadata: { get offset() {return String(++reads);} } });
  assert.equal((await written.history())[0].extraMetadata.offset, '1');
  assert.equal(reads, 1);
});

test('whole-row delete keys leave validation of unrelated fields to the schema reader', async () => {
  const table = await (await createTable(new MemoryStorage(), schema, { recordKey: 'id' })).append(rows);
  const next = await table.delete({ keys: [{ id: 'A', extras: new Map([[1, 'unused']]) }] });
  assert.deepEqual(await tenants(next), ['B', 'C']);
});

for (const type of ['copy-on-write', 'merge-on-read']) {
  const orders = async (storage = new MemoryStorage()) =>
    (await createTable(storage, schema, { type, recordKey: 'id', partitionBy: 'tenant' })).append(rows);

  test(type + ' preserves the scalar type of a Variant decimal reused in a patch', async () => {
    const fields = s.struct({ id: s.integer(), data: s.variant() });
    const empty = await createTable(new MemoryStorage(), fields, { type, recordKey: 'id' });
    const amount = variantScalar.variantScalar({ type: 'decimal', unscaled: 123n, scale: 2 });
    const table = await empty.append([{ id: 1, data: { amount } }]);
    const { data } = await table.get(1);
    const updated = await table.update({ values: { data } });
    const result = (await updated.get(1)).data.amount;
    assert.ok(variantScalar.isVariantScalar(result));
    assert.deepEqual(result, amount);
  });

  test(type + ' deletes the requested partition even when its object is reused immediately', async () => {
    const storage = new MemoryStorage();
    const table = await orders(storage);
    const partition = { tenant: 'A' };
    const pending = table.deletePartitions([partition]);
    partition.tenant = 'B';
    const next = await pending;
    assert.deepEqual(await tenants(next), ['B', 'C']);
    assert.deepEqual(await tenants(await openTable(storage)), ['B', 'C']);
    assert.deepEqual(await tenants(await next.asOf(table.instant)), ['A', 'B', 'C']);
    assert.deepEqual(await tenants(await next.restore(table.instant)), ['A', 'B', 'C']);
  });

  test(type + ' captures each partition as it is yielded and rejects an invalid batch together', async () => {
    const table = await orders();
    function* partitions() {
      const key = { tenant: 'A' };
      yield key;
      key.tenant = 'B';
      yield key;
      key.tenant = 'C';
    }
    await assert.rejects(table.deletePartitions(['A', {}]), { code: 'INVALID_ARGUMENT' });
    assert.equal((await table.latest()).instant, table.instant);
    assert.deepEqual(await tenants(await table.deletePartitions(partitions())), ['C']);
  });

  test(type + ' uses the submitted signal for the write and the subsequent read', async () => {
    const table = await orders();
    const controller = new AbortController();
    const options = { signal: controller.signal };
    const pending = table.upsert([{ ...rows[0], n: 10 }], options);
    options.signal = AbortSignal.abort();
    const updated = await pending;
    assert.equal((await updated.get('A')).n, 10);
    options.signal = controller.signal;
    const cancelled = updated.deletePartitions(['A'], options);
    options.signal = undefined;
    const reason = new Error('stop');
    controller.abort(reason);
    await assert.rejects(cancelled, reason);
    assert.equal((await updated.latest()).instant, updated.instant);
  });

  test(type + ' keeps shared views private across filters, nested patches, keys and partitions', async () => {
    const fields = s.struct({ id: s.binary(), tenant: s.binary(), info: s.map(s.array(s.binary())) });
    const empty = await createTable(new MemoryStorage(), fields, { type, recordKey: 'id', partitionBy: 'tenant' });
    const table = await empty.append([1, 2, 3, 4].map(n => ({ id: Uint8Array.of(n), tenant: Uint8Array.of(n), info: new Map() })));
    const selector = shared(1);
    const value = shared(99);
    const pending = table.update({
      where: { column: 'id', op: 'in', values: [selector] }, values: { info: new Map([['items', [value]]]) },
    });
    selector.fill(2);
    value.fill(88);
    const updated = await pending;
    assert.deepEqual((await updated.get(Uint8Array.of(1))).info, new Map([['items', [Uint8Array.of(99)]]]));
    const byKey = updated.delete({ keys: [selector] });
    selector.fill(3);
    const filtered = (await byKey).delete({ where: { column: 'id', op: 'eq', value: selector } });
    selector.fill(4);
    const byPartition = (await filtered).deletePartitions([{ tenant: selector }]);
    selector.fill(1);
    assert.deepEqual((await (await byPartition).read()).map(row => row.id[0]), [1]);
  });

  test(type + ' resolves savepoint and restore dates as supplied before taking the lock', async () => {
    const table = await orders();
    const first = (await table.history())[0].startedAt;
    const next = await table.deletePartitions('A');
    const second = (await next.history())[0].startedAt;
    const target = new Date(first);
    const saving = next.savepoint({ at: target });
    target.setTime(second.getTime());
    const saved = await saving;
    assert.deepEqual((await saved.savepoints()).map(point => point.instant), [table.instant]);
    target.setTime(first.getTime());
    const restoring = saved.restore(target);
    target.setTime(second.getTime());
    const restored = await restoring;
    assert.deepEqual(await tenants(restored), ['A', 'B', 'C']);
    target.setTime(first.getTime());
    const removing = restored.deleteSavepoint(target);
    target.setTime(0);
    assert.deepEqual(await (await removing).savepoints(), []);
  });

  test(type + ' clusters only the requested partitions', async () => {
    const table = await orders();
    const names = async source => Object.fromEntries((await source.read({ columns: ['tenant', '_hoodie_file_name'] }))
      .map(row => [row.tenant, row._hoodie_file_name]));
    const before = await names(table);
    const key = { tenant: 'A' };
    const pending = table.cluster({ partitions: [key], by: 'n' });
    key.tenant = 'B';
    const after = await names(await pending);
    assert.notEqual(after.A, before.A);
    assert.equal(after.B, before.B);
    assert.equal(after.C, before.C);
  });
}

test('compaction uses the partitions selected when the call started', async () => {
  const empty = await createTable(new MemoryStorage(), schema, { type: 'merge-on-read', recordKey: 'id', partitionBy: 'tenant' });
  const table = await (await empty.append(rows)).update({ values: { n: 99 } });
  const key = { tenant: 'A' };
  const pending = table.compact({ partitions: [key] });
  key.tenant = 'B';
  const result = await (await pending).read({ mode: 'read-optimized' });
  assert.deepEqual(result.filter(row => row.n === 99).map(row => row.tenant), ['A']);
});
