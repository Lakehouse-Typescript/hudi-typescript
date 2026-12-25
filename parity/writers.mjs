// Several processes write to one table at the same time, and get killed at random moments. Each one owns some keys and says what it does,
// so after each kill its rows must be as before or as after the write that was under way. Another writer creates and drops indexes, and
// checks that filters find the same rows with them.
// usage: node writers.mjs [--seconds 60] [--processes 4] [--type merge-on-read] [--index record]
import { fork } from 'node:child_process';
import { mkdirSync, rmSync } from 'node:fs';
import { setTimeout as sleep } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { parseArgs } from 'node:util';
import { createTable, openTable, s } from '../dist/index.js';
import { work } from './engines.mjs';
import { checkMetadata } from './metadata-check.mjs';

const { values: args } = parseArgs({ options: {
  seconds: { type: 'string', default: '60' }, processes: { type: 'string', default: '4' }, type: { type: 'string', default: 'merge-on-read' }, index: { type: 'string', default: 'record' },
  writer: { type: 'string' },
} });
const path = `${work}/writers`;
const roll = (sides) => Math.floor(Math.random() * sides);
const settings = {
  'hoodie.clean.commits.retained': 3, 'hoodie.keep.min.commits': 5, 'hoodie.keep.max.commits': 8, 'hoodie.metadata.compact.max.delta.commits': 4,
  'hoodie.compact.inline': args.type === 'merge-on-read', 'hoodie.compact.inline.max.delta.commits': 4, 'hoodie.write.num.retries.on.conflict.failures': 50,
  ...args.index === 'bucket' && { 'hoodie.index.type': 'BUCKET', 'hoodie.bucket.index.num.buckets': 4 },
};
const text = (rows) => JSON.stringify(rows.map(({ id, n }) => [id, n]).sort());

/** One of the processes. Tells the rows that it is about to have, writes them, and tells that it did. */
async function write(name) {
  let table = await openTable(path, settings);
  let rows = (await table.read({ columns: ['id', 'city', 'n'] })).filter(({ id }) => id.startsWith(`${name}-`));
  let isStopped = false;
  process.on('message', () => {isStopped = true;});
  for (let ts = Date.now(); !isStopped; ts = Date.now()) {
    const given = Array.from({ length: 1 + roll(10) }, () => roll(30)).map((number) => ({ id: `${name}-${number}`, city: 'xyz'[number % 3], n: roll(1000), ts }));
    const unique = [...new Map(given.map((row) => [row.id, row])).values()];
    const most = roll(400);
    const [next, run] = [
      [[...rows.filter(({ id }) => !unique.some((row) => row.id === id)), ...unique], () => table.upsert(unique)],
      [rows.filter(({ n }) => n >= most), () => table.delete({ where: ({ id, n }) => id.startsWith(`${name}-`) && n < most })],
      [rows, () => args.type === 'merge-on-read' ? table.compact() : table.clean({ retainCommits: 2 })],
      [rows, () => args.index === 'bucket' ? table.clean({ retainCommits: 2 }) : table.cluster()],
    ][[0, 0, 0, 0, 1, 1, 2, 3][roll(8)]];
    process.send({ next });
    try {
      table = await run();
      rows = next;
      process.send({ done: true });
    } catch (error) {
      if (error.code !== 'COMMIT_CONFLICT') {throw error;}
      process.send({ done: false });
      table = await table.latest();
    }
  }
  process.disconnect();
}

const indexes = [
  { type: 'secondary', column: 'n' }, { type: 'expression', column: 'city', function: 'upper' }, { type: 'bloom' }, { type: 'column-stats' },
].slice(args.index === 'record' ? 0 : 1);

/** Creates an index that is not there or drops one that is, and compares filters with and without the indexes. */
async function changeIndexes() {
  const table = await openTable(path, { ...settings, uniqueKeys: true });
  const present = (await table.indexes()).map(({ type, name }) => ({ type, name }));
  const index = indexes[roll(indexes.length)];
  const old = present.find(({ type }) => type === index.type);
  let next;
  try {next = await (old ? table.dropIndex(old.name) : table.createIndex(index));} catch (error) {
    if (error.code !== 'COMMIT_CONFLICT') {throw error;}
    return 0;
  }
  const rows = await next.read();
  const some = rows[roll(rows.length)] ?? { id: 'none', n: 1, city: 'x' };
  for (const [where, matches] of [
    [`n = ${some.n}`, ({ n }) => n === some.n], [`upper(city) = '${some.city.toUpperCase()}'`, ({ city }) => city === some.city], [`id = '${some.id}'`, ({ id }) => id === some.id],
    [`n > ${some.n}`, ({ n }) => n > some.n],
  ]) {
    const found = text(await next.read({ where }));
    if (found !== text(rows.filter(matches))) {throw new Error(`${where} finds ${found}\ninstead of ${text(rows.filter(matches))}\nafter ${old ? 'dropping' : 'creating'} ${JSON.stringify(index)}`);}
  }
  return 1;
}

async function main() {
  rmSync(path, { recursive: true, force: true });
  mkdirSync(path, { recursive: true });
  await createTable(path, s.struct({ id: s.string(), city: s.string(), n: s.integer(), ts: s.long() }), {
    type: args.type, recordKey: 'id', orderingFields: 'ts', partitionBy: 'city', recordIndex: args.index === 'record', ...settings,
  });
  const writers = Array.from({ length: Number(args.processes) }, (_, index) => ({ name: `w${index}`, rows: [], writes: 0 }));
  const start = (writer) => {
    writer.process = fork(fileURLToPath(import.meta.url), [...process.argv.slice(2), '--writer', writer.name]);
    writer.end = new Promise((resolve) => {writer.process.on('exit', resolve);});
    writer.process.on('message', ({ next, done }) => {
      if (next) {writer.next = next; return;}
      if (done) {writer.rows = writer.next; writer.writes++;}
      writer.next = undefined;
    });
  };
  const rowsOf = async ({ name }) => (await (await openTable(path, settings)).read()).filter(({ id }) => id.startsWith(`${name}-`));
  for (const writer of writers) {start(writer);}
  let kills = 0;
  let changes = 0;
  let midway = 0;
  for (const until = Date.now() + Number(args.seconds) * 1000; Date.now() < until;) {
    await sleep(300 + roll(1500));
    const writer = writers[roll(writers.length)];
    if (writer.process.exitCode !== null) {throw new Error(`${writer.name} ended with ${writer.process.exitCode}`);}
    writer.process.kill('SIGKILL');
    await writer.end;
    kills++;
    const found = await rowsOf(writer);
    if (writer.next) {midway++;}
    if (writer.next && text(found) === text(writer.next)) {writer.rows = writer.next;}
    if (text(found) !== text(writer.rows)) {throw new Error(`${writer.name} has ${text(found)}\ninstead of ${text(writer.rows)}\nor ${writer.next && text(writer.next)}`);}
    writer.next = undefined;
    start(writer);
    changes += await changeIndexes();
  }
  for (const writer of writers) {
    writer.process.send('stop');
    if (await writer.end !== 0) {throw new Error(`${writer.name} fails at the end`);}
    if (text(await rowsOf(writer)) !== text(writer.rows)) {throw new Error(`${writer.name} has wrong rows at the end`);}
  }
  const wrong = await checkMetadata(path);
  if (wrong.length > 0) {throw new Error(wrong.join('\n'));}
  console.log(`${kills} processes killed, ${midway} of them in a write. ${writers.reduce((sum, { writes }) => sum + writes, 0)} writes are all there, next to ${changes} changes of indexes`);
  rmSync(path, { recursive: true });
}

await (args.writer === undefined ? main() : write(args.writer));
