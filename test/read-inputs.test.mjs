import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createTable, MemoryStorage, s } from '../dist/index.js';

const schema = s.struct({ tenant: s.string(), id: s.integer(), total: s.integer() });
const rows = [{ tenant: 'A', id: 1, total: 10 }, { tenant: 'B', id: 1, total: 99 }];

for (const type of ['copy-on-write', 'merge-on-read']) {
  async function orders(options = {}) {
    const empty = await createTable(new MemoryStorage(), schema, {
      type, recordKey: ['tenant', 'id'], partitionBy: 'tenant', ...options,
    });
    return empty.upsert(rows);
  }

  test(type + ' captures composite keys as the caller supplies them', async () => {
    const table = await orders();
    const key = { tenant: 'A', id: 1 };
    const first = table.get(key);
    key.tenant = 'B';
    assert.deepEqual(await first, rows[0]);

    function* keys() {
      yield key;
      key.tenant = 'A';
      yield key;
      key.id = 2;
    }
    assert.deepEqual(await table.getAll(keys(), { columns: ['total'] }), [{ total: 99 }, { total: 10 }]);
    await assert.rejects(table.getAll({}), { code: 'INVALID_ARGUMENT' });
  });

  test(type + ' copies dates and the visible bytes of nested keys and filter values', async () => {
    const fields = s.struct({ key: s.struct({ id: s.binary() }), at: s.timestamp(), total: s.integer() });
    const empty = await createTable(new MemoryStorage(), fields, { type, recordKey: 'key.id' });
    const table = await empty.upsert([
      { key: { id: Uint8Array.of(1) }, at: 1000n, total: 10 },
      { key: { id: Uint8Array.of(2) }, at: 2000n, total: 99 },
    ]);
    const id = new Uint8Array(new SharedArrayBuffer(3), 1, 1).fill(1);
    const at = new Date(1);
    const first = table.get({ key: { id } }, { columns: ['total'] });
    const selected = table.read({ columns: ['total'], where: { op: 'and', predicates: [
      { column: 'key.id', op: 'in', values: [id] }, { column: 'at', op: 'eq', value: at },
    ] } });
    id.fill(2);
    at.setTime(2);
    assert.deepEqual(await first, { total: 10 });
    assert.deepEqual(await selected, [{ total: 10 }]);
  });

  test(type + ' keeps row and columnar filters consistent across planning, pruning and decoding', async () => {
    const table = await orders({ uniqueKeys: true, recordIndex: true });
    for (const range of [{}, { since: 'earliest' }]) {
      const tenant = { column: 'tenant', op: 'in', values: ['A'] };
      const id = { column: 'id', op: 'eq', value: 1 };
      const options = { ...range, columns: ['total'], where: { op: 'and', predicates: [tenant, id] } };
      const first = table.read(options);
      const firstColumns = table.readColumnar(options);
      tenant.values[0] = 'B';
      options.columns[0] = 'tenant';
      const second = table.read(options);
      id.value = 2;
      assert.deepEqual(await first, [{ total: 10 }]);
      const { columns, rowCount } = await firstColumns;
      assert.equal(rowCount, 1);
      assert.deepEqual(Array.from(columns.total), [10]);
      assert.deepEqual(await second, [{ tenant: 'B' }]);
    }
  });

  test(type + ' retains the original callback and function arguments during an incremental read', async () => {
    const table = await orders();
    const args = { pos: 1, len: 1 };
    const where = { op: 'not', predicate: { column: 'tenant', function: 'substring', options: args, op: 'eq', value: 'B' } };
    const reports = [];
    const options = { since: 'earliest', where, onProgress: report => reports.push(report) };
    const pending = table.read(options);
    options.onProgress = () => assert.fail('used a replacement callback');
    args.pos = 2;
    assert.deepEqual(await pending, [rows[0]]);
    assert.ok(reports.length > 0);
  });

  test(type + ' captures stream options at the first pull and keeps the original cancellation signal', async () => {
    const table = await orders();
    for (const method of ['scan', 'scanColumnar', 'changes']) {
      const controller = new AbortController();
      const options = { columns: ['tenant'], since: 'earliest', signal: controller.signal };
      const stream = table[method](options);
      options.columns = ['total'];
      const first = stream.next();
      options.columns[0] = 'id';
      options.signal = new AbortController().signal;
      const { value } = await first;
      if (method === 'scanColumnar') assert.deepEqual(Array.from(value.columns.total), [10]);
      else if (method === 'changes') assert.deepEqual(Object.keys(value.after), ['total']);
      else assert.deepEqual(value, { total: 10 });
      const reason = new Error('stopped');
      controller.abort(reason);
      await assert.rejects(stream.next(), error => error === reason);
    }
  });
}
