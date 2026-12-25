// Times this package and hudi-rs on the same rows, each alone and on a table of its own.
// usage: node speed.mjs [--rows 1000000] [--type copy-on-write]
import { execFileSync } from 'node:child_process';
import { mkdirSync, rmSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { parseArgs } from 'node:util';
import { createTable, openTable, s } from '../dist/index.js';
import { work } from './engines.mjs';

const { values: { rows: count, type } } = parseArgs({ options: { rows: { type: 'string', default: '1000000' }, type: { type: 'string', default: 'copy-on-write' } } });
const total = Number(count);
const start = 1_735_100_000_000;
const cities = ['amsterdam', 'berlin', 'chennai', 'dublin', 'edinburgh', 'fukuoka', 'geneva', 'hanoi', 'istanbul', 'jakarta'];
const schema = s.struct({
  id: s.string(), city: s.string(), rider: s.string(), driver: s.string(), fare: s.double(), distance: s.double(), passengers: s.integer(), ts: s.long(), paid: s.boolean(),
});
const row = (number, later = 0) => ({
  id: `trip-${String(number).padStart(9, '0')}`, city: cities[number % 10], rider: `rider-${number * 7919 % 100_003}`, driver: `driver-${number * 104_729 % 10_007}`,
  fare: number * 37 % 10_000 / 100 + later, distance: number * 31 % 5000 / 10, passengers: number % 5 + 1, ts: BigInt(start + number + later), paid: number % 3 > 0,
});

const path = `${work}/speed/own`;
rmSync(`${work}/speed`, { recursive: true, force: true });
mkdirSync(`${work}/speed`, { recursive: true });
const own = {};
async function time(name, run, times = 3) {
  let best = Infinity;
  for (let turn = 0; turn < times; turn++) {
    const from = performance.now();
    await run();
    best = Math.min(best, performance.now() - from);
  }
  own[name] = Math.round(best);
}
async function columns(options) {
  let found = 0;
  for await (const batch of (await openTable(path)).scanColumnar(options)) {found += batch.rowCount;}
  return found;
}

const create = (location) => createTable(location, schema, { name: 'speed', type, recordKey: 'id', orderingFields: 'ts' });
// hudi-rs writes to tables that are there.
await create(`${work}/speed/rs`);
let table = await create(path);
const rows = Array.from({ length: total }, (_, number) => row(number));
await time('append all rows', async () => {table = await table.append(rows);}, 1);
rows.length = 0;
await time('read all rows as columns', () => columns());
await time('read all rows as objects', async () => (await openTable(path)).read(), 2);
await time('read 2 of 9 columns', () => columns({ columns: ['city', 'fare'] }));
await time('read 1 row in 1,000 by a filter', () => columns({ where: `ts >= ${start + total / 2} and ts < ${start + total / 2 + total / 1000}` }));
const changes = Array.from({ length: total / 10 }, (_, number) => row(number * 10 + 3, 5));
await time('upsert 10% of the rows', async () => {table = await table.upsert(changes);}, 1);
await time('read all rows as columns after it', () => columns());
if (type === 'merge-on-read') {await time('compact', async () => {table = await table.compact();}, 1);}
await time('delete 1% of the rows by key', async () => {table = await table.delete({ keys: changes.slice(0, total / 100).map(({ id }) => id) });}, 1);

const script = fileURLToPath(new URL('speed.py', import.meta.url));
const other = JSON.parse(execFileSync(`${work}/venv/bin/python`, ['-I', script, `${work}/speed/rs`, String(total), type], { stdio: ['ignore', 'pipe', 'ignore'], env: { ...process.env, TZ: 'UTC' } }));
console.log(`${total.toLocaleString('en')} rows, ${type}, in milliseconds\n\n| | hudi-typescript | hudi-rs |\n| --- | ---: | ---: |`);
for (const [name, value] of Object.entries(own)) {console.log(`| ${name} | ${value.toLocaleString('en')} | ${other[name]?.toLocaleString('en') ?? ''} |`);}
rmSync(`${work}/speed`, { recursive: true });
