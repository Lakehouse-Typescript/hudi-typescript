// One engine plans a compaction or a clustering, both write while the plan waits, and the other engine carries it out.
// usage: node plans.mjs [--from 1] [--to 40]
import { execFile } from 'node:child_process';
import { rmSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { parseArgs, promisify } from 'node:util';
import { FileStorage } from '../dist/fs-storage.js';
import { createTable, openTable, s } from '../dist/index.js';
import { readTableConfig } from '../dist/table-config.js';
import { loadTimeline } from '../dist/timeline.js';
import { dice } from './dice.mjs';
import { ask, stopEngines, work } from './engines.mjs';
import { checkMetadata } from './metadata-check.mjs';
import { mortal } from './mortal.mjs';

const { values: args } = parseArgs({ options: {
  from: { type: 'string', default: '1' }, to: { type: 'string', default: '40' }, stop: { type: 'string' }, changes: { type: 'string' }, service: { type: 'string' },
} });
const schema = s.struct({ id: s.string(), city: s.string(), n: s.integer(), ts: s.long() });
const columns = [['id', 'string', false], ['city', 'string', false], ['n', 'int', false], ['ts', 'long', false]];
const text = (rows) => rows.map(({ id, city, n, ts }) => JSON.stringify([id, city, n, Number(ts)])).sort().join('\n');

const carryOut = (service, table) => service === 'compaction' ? table.compact() : table.cluster({ by: 'n' });
const own = { 'hoodie.parquet.small.file.limit': 0 };

// A process of its own that begins with the service and ends at one of its changes to the storage.
if (args.stop !== undefined) {
  const { storage, death } = mortal(new FileStorage(args.stop), Number(args.changes));
  console.log(await Promise.race([death, openTable(storage, own).then((table) => carryOut(args.service, table)).then(() => 'its end')]));
  process.exit();
}

async function unfinished(path) {
  const storage = new FileStorage(path);
  const { instants } = await loadTimeline(storage, await readTableConfig(storage));
  return instants.filter(({ state }) => state !== 'completed');
}

const taken = { Spark: 0, 'this package': 0, begun: 0 };

async function run(seed) {
  const { roll, pick } = dice(seed);
  const service = pick(['compaction', 'compaction', 'clustering']);
  const config = {
    service, planner: pick(['Spark', 'this package']), type: service === 'compaction' ? 'merge-on-read' : pick(['copy-on-write', 'merge-on-read']),
    version: pick([9, 9, 8]), isPartitioned: roll(3) > 0, recordIndex: roll(2) === 0,
  };
  const path = `${work}/plans/${seed}`;
  rmSync(path, { recursive: true, force: true });
  const steps = [];
  const rows = new Map();
  let serial = 0;
  const change = (ids) => ids.map((id) => {
    const row = { id: String(id), city: 'xyz'[id % 3], n: roll(1000), ts: BigInt(++serial) };
    rows.set(row.id, row);
    return row;
  });
  const options = {
    'hoodie.table.name': 'plans', 'hoodie.datasource.write.recordkey.field': 'id', 'hoodie.datasource.write.precombine.field': 'ts', 'hoodie.write.auto.upgrade': 'false',
    'hoodie.write.table.version': String(config.version), 'hoodie.datasource.write.table.type': config.type.replaceAll('-', '_').toUpperCase(), 'hoodie.upsert.shuffle.parallelism': '2',
    'hoodie.parquet.small.file.limit': '0', ...config.isPartitioned && { 'hoodie.datasource.write.partitionpath.field': 'city' },
    ...config.recordIndex && { 'hoodie.metadata.global.record.level.index.enable': 'true' },
  };
  const write = async (engine, ids) => {
    steps.push(`${engine} writes`);
    const list = change(ids);
    if (engine === 'Spark') {await ask('spark', { op: 'upsert', path, columns, rows: list.map((row) => ({ ...row, ts: Number(row.ts) })), options });} else {await (await openTable(path, own)).upsert(list);}
  };
  const some = () => Array.from({ length: 1 + roll(5) }, () => roll(24));
  // Rows in files that a clustering is about to replace have to wait for it, so these are new.
  let fresh = 100;
  const during = () => service === 'clustering' ? [fresh++, fresh++] : [...new Set(some())];
  const check = async () => {
    const wanted = text([...rows.values()]);
    if (text(await (await openTable(path)).read()) !== wanted) {throw new Error('this package reads other rows');}
    if (text(await ask('spark', { op: 'read', path })) !== wanted) {throw new Error('Spark reads other rows');}
  };
  try {
    const made = await createTable(path, schema, {
      name: 'plans', tableVersion: config.version, type: config.type, recordKey: 'id', orderingFields: 'ts', recordIndex: config.recordIndex, ...config.isPartitioned && { partitionBy: 'city' }, ...own,
    });
    await made.append(change(Array.from({ length: 24 }, (_, id) => id)));
    for (let count = 1 + roll(3); count > 0; count--) {await write(pick(['Spark', 'this package']), [...new Set(some())]);}

    // Without its version, Spark would upgrade the metadata table on the way, and wait for its own lock where another writer left something.
    const version = `options => 'hoodie.write.table.version=${config.version},hoodie.write.auto.upgrade=false,hoodie.compact.inline.max.delta.commits=1'`;
    const procedures = { compaction: (op) => `run_compaction(op => '${op}', path => '${path}', ${version})`, clustering: (op) => `run_clustering(op => '${op}', path => '${path}', order => 'n', ${version})` };
    const call = (op) => ask('spark', { op: 'sql', statement: `call ${procedures[service](op)}` });
    if (config.planner === 'Spark') {
      steps.push('Spark plans');
      await call('schedule');
    } else {
      const { stdout } = await promisify(execFile)(process.execPath, [fileURLToPath(import.meta.url), '--stop', path, '--changes', String(roll(24)), '--service', service]);
      steps.push(`this package stops at ${stdout.trim()}`);
    }
    await check();
    for (let count = roll(3); count > 0; count--) {
      await write(pick(['Spark', 'this package']), during());
      await check();
    }
    const other = config.planner === 'Spark' ? 'this package' : 'Spark';
    steps.push(`${other} carries out`);
    const waiting = (await unfinished(path)).find(({ action }) => action === service);
    if (other === 'Spark') {await call(service === 'compaction' ? 'run' : 'execute');} else {await carryOut(service, await openTable(path, own));}
    await check();
    for (const engine of ['Spark', 'this package']) {
      await write(engine, [...new Set(some())]);
      await check();
    }
    if (waiting) {
      taken[other]++;
      if (waiting.state === 'inflight') {taken.begun++;}
    }
    const left = [...(await unfinished(path)).map(({ fileName }) => `${fileName} is left`), ...await checkMetadata(path)];
    if (left.length > 0) {throw new Error(left.join('\n'));}
    rmSync(path, { recursive: true });
    return true;
  } catch (error) {
    console.log(`plan ${seed} ${JSON.stringify(config)}\n  ${steps.join(', ')}\n  ${error.stack}`);
    return false;
  }
}

const seeds = Array.from({ length: Number(args.to) - Number(args.from) + 1 }, (_, index) => Number(args.from) + index);
let good = 0;
for (const seed of seeds) {good += Number(await run(seed));}
console.log(`${good} of ${seeds.length} tables have the same rows everywhere. Spark carried out ${taken.Spark} plans of this package, ${taken.begun} of them begun, and this package ${taken['this package']} of Spark`);
stopEngines();
process.exitCode = good === seeds.length ? 0 : 1;
