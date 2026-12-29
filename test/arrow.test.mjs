import assert from 'node:assert/strict';
import { test } from 'node:test';
import { decimal, field, fixedSizeList, RecordBatch, schema, Table, tableFromIPC, tableToIPC, timestamp } from 'arrow-typescript';
import { createTable, MemoryStorage, s } from 'hudi-typescript';
import { arrowSchema, scanArrow } from 'hudi-typescript/arrow';
import { openTable } from 'hudi-typescript/browser';

const fields = s.struct({
  id: s.long(), city: s.string().nullable(), flag: s.boolean(), count: s.integer(), score: s.float(), amount: s.double(),
});
const firstId = 1n << 53n;
const rows = [null, '東京', '', 'Oslo', null].map((city, i) => ({
  id: firstId + BigInt(i), city, flag: i % 2 === 0, count: i, score: i / 2, amount: 1 / (i + 1),
}));
const create = (options = {}) => createTable(new MemoryStorage(), fields, { recordKey: 'id', ...options });
const batches = (table, options) => Array.fromAsync(scanArrow(table, options));
const read = async (table, options) => (await batches(table, options)).flatMap((batch) => batch.toArray());

test('a schema stays stable across all-null, populated and partial batches and IPC', async () => {
  const table = await (await create()).append(rows);
  const expected = schema([
    field('id', 'int64', false), field('city', 'utf8'), field('flag', 'bool', false),
    field('count', 'int32', false), field('score', 'float32', false), field('amount', 'float64', false),
  ]);
  assert.deepEqual(arrowSchema(table), expected);
  const parts = await batches(table, { batchSize: 2 });
  assert.deepEqual(parts.map((batch) => batch.numRows), [2, 2, 1]);
  for (const batch of parts) {
    assert.ok(batch instanceof RecordBatch);
    assert.deepEqual(batch.schema, expected);
  }
  assert.deepEqual(parts[0].getChild('id').toArray(), [9007199254740992n, 9007199254740993n]);
  assert.equal(parts[2].getChild('city').nullCount, 1);
  const data = new Table(expected, parts);
  for (const format of ['file', 'stream']) {assert.deepEqual(tableFromIPC(tableToIPC(data, format)).toArray(), rows);}
});

for (const type of ['copy-on-write', 'merge-on-read']) {
  test(type + ' shares merges, history, row order, filters and metadata with row scans', async () => {
    const first = await (await create({ type, orderingFields: 'count' })).upsert(rows);
    const [start] = await first.history();
    const second = await first.upsert([{ ...rows[0], city: 'Lima', count: 10 }, { ...rows[1], city: 'late', count: 0 }]);
    const [end] = await second.history();
    const latest = await second.delete({ keys: [rows[4].id] });
    const columns = ['city', '_hoodie_commit_time', 'id', '_hoodie_record_key', '_hoodie_file_name', '_hoodie_partition_path', '_hoodie_commit_seqno'];
    assert.deepEqual(arrowSchema(latest, { columns }).fields.map(({ name }) => name), columns);
    for (const options of [
      { columns }, { columns, where: 'flag = true', limit: 1 }, { columns, mode: 'read-optimized' },
      { columns, where: (row) => row.count >= 2 }, { columns, since: start.completionTime, until: end.completionTime },
    ]) {
      assert.deepEqual(await read(latest, { ...options, batchSize: 1 }), await latest.read(options));
    }
    const before = await latest.asOf(first.instant);
    assert.deepEqual(await read(before), await first.read());
    const updates = await read(latest, { since: start.completionTime, until: end.completionTime });
    assert.deepEqual(updates, [{ ...rows[0], city: 'Lima', count: 10 }]);
    assert.equal((await read(latest)).length, 4);
  });
}

test('browser readers, historical schemas and empty projections keep the declared shape and row counts', async () => {
  const storage = new MemoryStorage();
  const start = await (await createTable(storage, fields, { recordKey: 'id' })).append(rows);
  await start.addColumns({ label: s.string().nullable() });
  const current = await openTable(storage);
  const previous = await current.asOf(start.instant);
  assert.deepEqual(arrowSchema(previous), arrowSchema(start));
  assert.throws(() => arrowSchema(previous, { columns: ['label'] }), { code: 'INVALID_ARGUMENT' });
  assert.deepEqual(arrowSchema(current, { columns: ['label'] }), schema([field('label', 'utf8')]));
  assert.deepEqual(await read(current, { columns: ['label'] }), rows.map(() => ({ label: null })));
  assert.deepEqual(await batches(current, { where: 'count > 100' }), []);
  assert.deepEqual(await batches(current, { limit: 0 }), []);
  const parts = await batches(current, { columns: [], where: 'flag = true', batchSize: 2 });
  assert.deepEqual(parts.map(({ numRows, numCols }) => [numRows, numCols]), [[2, 0], [1, 0]]);
  assert.deepEqual(new Table(arrowSchema(current, { columns: [] }), parts).toArray(), [{}, {}, {}]);
});

test('dates, declared time units, nested decimals, bytes, maps and vector lanes survive IPC', async () => {
  const layout = s.struct({
    id: s.long(), paid: s.decimal(20, 4), day: s.date(), at: s.timestamp(), local: s.timestampNtz(),
    ms: s.timestampMillis(), localMs: s.timestampNtzMillis(), time: s.time(), raw: s.binary(), fixed: s.fixed(2),
    uuid: s.uuid(), prices: s.array(s.decimal(12, 2).nullable()), ratings: s.map(s.integer().nullable()),
    embedding: s.vector(3).nullable(), nested: s.struct({ point: s.vector(2, 'double') }).nullable(),
    items: s.array(s.vector(2, 'int8').nullable()), places: s.map(s.vector(1).nullable()),
  });
  const input = {
    id: 9223372036854775807n, paid: '-9234567891234567.1234', day: '1969-12-31', at: -1n, local: 123n,
    ms: -1000n, localMs: 23000n, time: 3600000001n, raw: Uint8Array.of(0, 255, 8), fixed: Uint8Array.of(1, 2),
    uuid: '123e4567-e89b-42d3-a456-426614174000', prices: ['3.92', null], ratings: { A: 1, B: null },
    embedding: [1, 2, -3], nested: { point: [1.5, 1 / 3] }, items: [[-128, 127], null], places: { x: [2.5], y: null },
  };
  const table = await (await createTable(new MemoryStorage(), layout, { recordKey: 'id' })).append([
    input, { ...input, id: -(1n << 63n), embedding: null, nested: null },
  ]);
  const converted = new Table(arrowSchema(table), await batches(table));
  const restored = tableFromIPC(tableToIPC(converted, 'stream'));
  assert.deepEqual(restored.getChild('paid').type, decimal(20, 4));
  assert.deepEqual(restored.getChild('at').type, timestamp('us', 'UTC'));
  assert.deepEqual(restored.getChild('local').type, timestamp('us'));
  assert.deepEqual(restored.getChild('ms').type, timestamp('ms', 'UTC'));
  assert.deepEqual(restored.getChild('localMs').type, timestamp('ms'));
  assert.deepEqual(restored.getChild('embedding').type, fixedSizeList('float32', 3, false));
  const expected = {
    ...input, paid: -92345678912345671234n, day: -1, ms: -1n, localMs: 23n, prices: [392n, null],
    ratings: [['A', 1], ['B', null]], places: [['x', [2.5]], ['y', null]],
  };
  assert.deepEqual(restored.toArray(), [expected, { ...expected, id: -(1n << 63n), embedding: null, nested: null }]);
});

test('empty scans validate selected types, projections and batch sizes', async () => {
  const empty = await createTable(new MemoryStorage(), s.struct({ id: s.integer(), data: s.variant(), payload: s.blob() }), { recordKey: 'id' });
  for (const columns of [['payload'], ['data']]) {
    assert.throws(() => arrowSchema(empty, { columns }), { code: 'UNSUPPORTED_FEATURE', message: new RegExp(columns[0]) });
    await assert.rejects(scanArrow(empty, { columns }).next(), { code: 'UNSUPPORTED_FEATURE' });
  }
  assert.deepEqual(await batches(empty, { columns: ['id'] }), []);
  for (const columns of [['bad'], ['id', 'id'], Array(1), 'id']) {
    assert.throws(() => arrowSchema(empty, { columns }), { code: 'INVALID_ARGUMENT' });
    await assert.rejects(scanArrow(empty, { columns }).next(), { code: 'INVALID_ARGUMENT' });
  }
  for (const batchSize of [0, -1, 0.5, Infinity]) {
    await assert.rejects(scanArrow(empty, { batchSize }).next(), { code: 'INVALID_ARGUMENT' });
  }
});

test('fixed-size lists keep their numeric width and validity across byte and batch boundaries', async () => {
  const layout = s.struct({
    id: s.integer(), point: s.vector(2, 'double').nullable(), flags: s.vector(3, 'int8').nullable(),
    digits: s.vector(2).doc('Two features'),
  });
  const input = Array.from({ length: 23 }, (_, id) => ({
    id, point: id % 3 === 1 ? null : [id, 1 / 3], flags: id < 9 || id === 16 ? null : [-128, id, 127], digits: [id, -0.25],
  }));
  const table = await (await createTable(new MemoryStorage(), layout, { recordKey: 'id' })).append(input);
  const parts = await batches(table, { batchSize: 9 });
  assert.deepEqual(parts.map((batch) => batch.numRows), [9, 9, 5]);
  assert.deepEqual(parts.map((batch) => batch.getChild('flags').nullCount), [9, 1, 0]);
  assert.equal(parts[0].getChild('point').children[0].type, 'float64');
  assert.equal(parts[0].getChild('flags').children[0].type, 'int8');
  assert.equal(parts[0].schema.fields[3].metadata['hudi.doc'], 'Two features');
  const result = new Table(arrowSchema(table), parts);
  assert.deepEqual(tableFromIPC(tableToIPC(result, 'file')).toArray(), input);
});

test('options are captured at first pull and the original signal cancels buffered and final batches', async () => {
  const table = await (await create()).append(rows);
  const reason = new Error('stopped');
  for (const limit of [1, 5]) {
    const controller = new AbortController();
    const options = { columns: ['city'], batchSize: 1, signal: controller.signal, limit };
    const stream = scanArrow(table, options);
    options.columns = ['id'];
    const first = stream.next();
    options.columns[0] = 'count';
    options.signal = new AbortController().signal;
    assert.deepEqual((await first).value.toArray(), [{ id: firstId }]);
    controller.abort(reason);
    await assert.rejects(stream.next(), (error) => error === reason);
    assert.equal((await stream.next()).done, true);
  }
  for (const callback of ['where', 'onProgress']) {
    const controller = new AbortController();
    const stop = () => {controller.abort(reason); return true;};
    await assert.rejects(batches(table, { signal: controller.signal, [callback]: stop }), (error) => error === reason);
  }
  const empty = await create();
  await assert.rejects(scanArrow(empty, { signal: AbortSignal.abort(reason) }).next(), (error) => error === reason);
});

test('stopping early skips later filters and releases the scan', async () => {
  const table = await (await create({ partitionBy: 'count' })).append(rows);
  let evaluated = 0;
  const stream = scanArrow(table, { batchSize: 1, where: () => {evaluated++; return true;} });
  assert.equal(evaluated, 0);
  for await (const batch of stream) {
    assert.equal(batch.numRows, 1);
    break;
  }
  assert.equal(evaluated, 1);
  assert.equal((await stream.next()).done, true);
  assert.deepEqual(await read(table), await table.read());
});
