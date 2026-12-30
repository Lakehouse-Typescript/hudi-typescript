// Run after npm run build. Add --type merge-on-read to include log updates.
import assert from 'node:assert/strict';
import { parseArgs } from 'node:util';
import { createTable, MemoryStorage, s } from '../dist/index.js';

const { values: { type } } = parseArgs({ options: { type: { type: 'string', default: 'copy-on-write' } } });
const rows = 65_536;
const partitions = 64;
const id = n => `trip-${String(n).padStart(8, '0')}`;
const ticket = n => Uint8Array.of(n >>> 24, n >>> 16, n >>> 8, n);
const trip = n => ({ id: id(n), city: `c${n % partitions}`, seq: n, ticket: ticket(n), fare: n / 100 });
const schema = s.struct({ id: s.string(), city: s.string(), seq: s.integer(), ticket: s.binary(), fare: s.double() });
const empty = await createTable(new MemoryStorage(), schema, { type, recordKey: 'id', partitionBy: 'city' });
let table = await empty.append(Array.from({ length: rows }, (_, n) => trip(n)), { 'hoodie.parquet.block.size': 131_072 });
if (type === 'merge-on-read') {
  table = await table.upsert(Array.from({ length: rows / 16 }, (_, n) => ({ ...trip(n * 13), fare: -1 })));
}

// Spread the requests across partitions and row groups, in a different order from the files.
const wanted = Array.from({ length: 4096 }, (_, n) => (n * 7919 + 91) % rows);
const keys = wanted.map(id);
const tickets = wanted.slice(0, 512);
const columns = ['seq'];
const sorted = list => list.toSorted((a, b) => a - b);
async function measure(label, run, expected, ordered = false) {
  const times = [];
  const target = ordered ? expected : sorted(expected);
  for (let round = -2; round < 7; round++) {
    const start = performance.now();
    const result = await run();
    const elapsed = performance.now() - start;
    const found = result.map(row => row.seq);
    assert.deepEqual(ordered ? found : sorted(found), target);
    if (round >= 0) {times.push(elapsed);}
  }
  console.log(`${label} (${expected.length} matches)  ${sorted(times)[3].toFixed(2)} ms`);
}

const read = (column, values) => () => table.read({ columns, where: { column, op: 'in', values } });
console.log(`${process.version}, ${type}, ${rows} rows, ${partitions} partitions, median of 7 reads`);
await measure('getAll', () => table.getAll(keys, { columns }), wanted, true);
await measure('string IN', read('id', keys), wanted);
await measure('binary IN', read('ticket', tickets.map(ticket)), tickets);
await measure('integer IN', read('seq', wanted), wanted);
await measure('small IN', read('seq', wanted.slice(0, 3)), wanted.slice(0, 3));
