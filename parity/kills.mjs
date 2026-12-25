// Stops a writer after each single change that it makes to the storage. What is left must read as before or as after the write,
// and the next writer must be able to go on and leave nothing behind.
// usage: node kills.mjs [--from 1] [--to 4] [--spark 0]
// --spark 20 also hands about every 20th table to Spark, which reads it and writes to it.
import { mkdirSync, rmSync, writeFileSync } from 'node:fs';
import { dirname } from 'node:path';
import { parseArgs } from 'node:util';
import { parseDataFile } from '../dist/file-names.js';
import { createTable, MemoryStorage, openTable, s } from '../dist/index.js';
import { processTag } from '../dist/process-tag.js';
import { readTableConfig } from '../dist/table-config.js';
import { loadTimeline } from '../dist/timeline.js';
import { dice } from './dice.mjs';
import { ask, stopEngines, work } from './engines.mjs';
import { checkMetadata } from './metadata-check.mjs';

const { values: args } = parseArgs({ options: { from: { type: 'string', default: '1' }, to: { type: 'string', default: '4' }, spark: { type: 'string', default: '0' } } });
const schema = s.struct({ id: s.string(), city: s.string(), n: s.integer(), note: s.string().nullable(), ts: s.long() });
const columns = [['id', 'string', false], ['city', 'string', false], ['n', 'int', false], ['note', 'string', true], ['ts', 'long', false]];

const text = (rows) => rows.map(({ id, city, n, note, ts }) => JSON.stringify([id, city, n, note ?? null, Number(ts)])).sort().join('\n');
const without = (rows, id) => rows.split('\n').filter((row) => row && !row.startsWith(`["${id}"`)).join('\n');

/** The files of a table whose writer is gone, under another path of the same length. */
async function copyOf(storage, to) {
  const gone = `999999999@${processTag().split('@')[1]}`;
  return new MemoryStorage(to, await Promise.all(storage.keys().map(async (key) => {
    const isOwned = key.includes('/.heartbeat/') || key.includes('/.locks/');
    if (!isOwned && !key.includes('/timeline/')) {return [key, await storage.read(key)];}
    const content = Buffer.from(await storage.read(key)).toString('latin1').replaceAll(storage.location, to);
    return [key, Buffer.from(isOwned ? content.replaceAll(processTag(), gone) : content, 'latin1')];
  })));
}

// A process that is gone has no timers. Those of a writer that is stopped here would run on, and keep its table in memory.
const timers = new Set();
const { setInterval: startTimer } = globalThis;
globalThis.setInterval = (...given) => {
  const timer = startTimer(...given);
  timers.add(timer);
  return timer;
};
const stopTimers = () => {
  for (const timer of timers) {clearInterval(timer);}
  timers.clear();
};

/** A storage that takes some changes and then answers nothing any more. */
function mortal(storage, changes) {
  const never = new Promise(() => {});
  let left = changes;
  let isDead = false;
  let die;
  const death = new Promise((resolve) => {die = resolve;});
  const pass = (name, isChange) => (...given) => {
    if (isDead) {return never;}
    if (isChange && left-- === 0) {
      isDead = true;
      stopTimers();
      die(`${name} ${given[0]}`);
      return never;
    }
    return storage[name](...given).then((value) => isDead ? never : value);
  };
  const methods = [['list'], ['read'], ['stat'], ['readVersioned'], ['create', true], ['replace', true], ['remove', true], ['removeDirectory', true], ['replaceVersion', true]];
  return { death, storage: { location: storage.location, ...Object.fromEntries(methods.map(([name, isChange]) => [name, pass(name, isChange)])) } };
}

async function run(seed) {
  const { roll, pick } = dice(seed);
  const config = { type: pick(['copy-on-write', 'merge-on-read']), isPartitioned: roll(3) > 0, index: pick(['none', 'record', 'secondary', 'bucket']), version: pick([9, 9, 8]), cdc: roll(3) === 0, upkeep: roll(3) > 0 };
  const isLog = config.type === 'merge-on-read';
  const settings = {
    ...config.index === 'bucket' && { 'hoodie.index.type': 'BUCKET', 'hoodie.bucket.index.num.buckets': 2 },
    ...config.upkeep && {
      'hoodie.clean.commits.retained': 1, 'hoodie.keep.min.commits': 2, 'hoodie.keep.max.commits': 3, 'hoodie.metadata.compact.max.delta.commits': 2,
      'hoodie.compact.inline': isLog, 'hoodie.compact.inline.max.delta.commits': 2,
    },
  };
  const place = (number) => `${work}/kills/${String(seed).padStart(5, '0')}/${String(number).padStart(6, '0')}/trips`;
  const read = async (storage) => text(await (await openTable(storage, settings)).read());
  const row = (id, ts) => ({ id: String(id), city: 'xyz'[Number(id) % 3], n: roll(100), note: pick([null, 'one', 'two']), ts: BigInt(ts) });
  const rows = (from, to, ts) => Array.from({ length: to - from }, (_, index) => row(from + index, ts));

  const start = new MemoryStorage(place(0));
  let table = await createTable(start, schema, {
    name: 'trips', tableVersion: config.version, type: config.type, recordKey: 'id', orderingFields: 'ts', recordIndex: ['record', 'secondary'].includes(config.index),
    changeDataCapture: config.cdc, ...config.isPartitioned && { partitionBy: 'city' }, ...settings,
  });
  table = await table.append(rows(0, 12, 1));
  if (config.index === 'secondary') {table = await table.createIndex({ type: 'secondary', column: 'note' });}
  table = await (await table.upsert(rows(3, 7, 2))).savepoint();
  const { instant: savepoint } = table;
  for (const change of [() => table, () => table.upsert(rows(5, 14, 3)), () => table.delete({ keys: ['1'] }), () => table.upsert(rows(8, 10, 4))]) {
    table = await change();
  }
  const [changed, added, last] = [rows(6, 9, 5), rows(20, 24, 5), row(30, 6)];
  const operations = {
    append: (one) => one.append(added), upsert: (one) => one.upsert([...changed, ...added]), delete: (one) => one.delete({ where: 'n < 50' }),
    update: (one) => one.update({ values: { n: -1 }, where: "city = 'x'" }), overwrite: (one) => one.overwrite(added), clean: (one) => one.clean({ retainCommits: 1 }),
    savepoint: (one) => one.savepoint(), deleteSavepoint: (one) => one.deleteSavepoint(savepoint), restore: (one) => one.restore(savepoint),
    ...isLog && { compact: (one) => one.compact() }, ...config.index !== 'bucket' && { cluster: (one) => one.cluster({ by: 'n' }) },
    ...config.isPartitioned && { deletePartitions: (one) => one.deletePartitions(['x']) },
    ...config.index === 'none' && { createIndex: (one) => one.createIndex({ type: 'record' }) }, ...config.index === 'secondary' && { dropIndex: (one) => one.dropIndex('note') },
  };

  const old = await read(start);
  let [copies, kills, given] = [0, 0, 0];
  const copy = (storage) => copyOf(storage, place(++copies));

  /** Files that belong to no commit, and commits that nobody finished. */
  const leftovers = async (storage) => {
    const timeline = await loadTimeline(storage, await readTableConfig(storage));
    const isWaiting = ({ action }) => action === 'compaction';
    const known = new Set([...timeline.instants.filter((instant) => instant.state === 'completed' || isWaiting(instant)), ...await timeline.archived()].map(({ time }) => time));
    const files = storage.keys().filter((key) => !key.startsWith('.hoodie/')).filter((key) => {
      const slash = key.lastIndexOf('/');
      const file = parseDataFile(key.slice(0, Math.max(0, slash)), key.slice(slash + 1), 1);
      return file && !known.has(file.instant);
    });
    const open = timeline.instants.filter((instant) => instant.state !== 'completed' && instant.action !== 'savepoint' && !isWaiting(instant)).map(({ fileName }) => fileName);
    return [...files, ...open].map((name) => `${name} is left`);
  };

  const recover = async (storage, wanted) => {
    const found = await read(storage);
    if (!wanted.includes(found)) {throw new Error(`reads neither as before nor as after\n${found}`);}
    let expected = found;
    const next = async () => (await openTable(storage, settings)).upsert([last]);
    await next().catch(async (error) => {
      if (!/did not finish/u.test(error.message)) {throw error;}
      expected = await read(await (await openTable(storage, settings)).restore(savepoint).then(() => storage));
      if (!wanted.includes(expected)) {throw new Error('the second restore gives other rows', { cause: error });}
      await next();
    });
    const now = await read(storage);
    if (without(now, 30) !== without(expected, 30) || !now.includes('["30"')) {throw new Error(`wrong rows after the next write\n${now}`);}
    const wrong = [...await checkMetadata(storage), ...await leftovers(storage)];
    if (wrong.length > 0) {throw new Error(wrong.join('\n'));}
  };

  const recoverWithSpark = async (storage, wanted) => {
    const path = storage.location;
    rmSync(path, { recursive: true, force: true });
    for (const key of storage.keys()) {
      mkdirSync(dirname(`${path}/${key}`), { recursive: true });
      writeFileSync(`${path}/${key}`, await storage.read(key));
    }
    const found = text(await ask('spark', { op: 'read', path }));
    if (!wanted.includes(found)) {throw new Error(`Spark reads neither as before nor as after\n${found}`);}
    const options = {
      'hoodie.table.name': 'trips', 'hoodie.datasource.write.recordkey.field': 'id', 'hoodie.datasource.write.precombine.field': 'ts', 'hoodie.write.table.version': String(config.version),
      'hoodie.datasource.write.table.type': config.type.replaceAll('-', '_').toUpperCase(), 'hoodie.write.auto.upgrade': 'false', 'hoodie.upsert.shuffle.parallelism': '2',
      ...Object.fromEntries(Object.entries(settings).map(([key, value]) => [key, String(value)])), ...config.isPartitioned && { 'hoodie.datasource.write.partitionpath.field': 'city' },
      ...config.cdc && { 'hoodie.table.cdc.enabled': 'true' }, ...['record', 'secondary'].includes(config.index) && { 'hoodie.metadata.global.record.level.index.enable': 'true', 'hoodie.index.type': 'RECORD_INDEX' },
    };
    await ask('spark', { op: 'upsert', path, columns, rows: [{ ...last, ts: Number(last.ts) }], options });
    for (const [reader, now] of [['Spark', text(await ask('spark', { op: 'read', path }))], ['this package', await read(path)]]) {
      if (without(now, 30) !== without(found, 30) || !now.includes('["30"')) {throw new Error(`${reader} reads wrong rows after a write by Spark\n${now}`);}
    }
    rmSync(path, { recursive: true });
  };

  for (const [name, write] of Object.entries(operations)) {
    const whole = await copy(start);
    await write(await openTable(whole, settings));
    const wanted = [old, await read(whole)];
    for (let changes = 0; ; changes++) {
      const storage = await copy(start);
      const one = mortal(storage, changes);
      const end = await Promise.race([one.death, openTable(one.storage, settings).then(write).then(() => undefined)]);
      if (end === undefined) {break;}
      kills++;
      try {
        // Now and then the writer that cleans up is stopped too.
        if (roll(3) === 0) {
          const second = await copy(storage);
          const other = mortal(second, roll(12));
          const how = await Promise.race([other.death, openTable(other.storage, settings).then((again) => again.upsert([last])).catch(() => {})]);
          if (how !== undefined && !(await read(await copy(second))).includes('["30"')) {
            kills++;
            await recover(await copy(second), wanted);
          }
        }
        // Spark takes no notice of a restore that somebody has to finish.
        if (name !== 'restore' && Number(args.spark) > 0 && roll(Number(args.spark)) === 0) {
          given++;
          await recoverWithSpark(await copy(storage), wanted);
        }
        await recover(await copy(storage), wanted);
      } catch (error) {
        console.log(`seed ${seed} ${JSON.stringify(config)}: ${name} stopped at change ${changes}, ${end}\n${error.stack}`);
        return false;
      }
    }
  }
  console.log(`seed ${seed}: ${kills} writers stopped in ${Object.keys(operations).length} operations${given > 0 ? `, ${given} tables given to Spark` : ''}`);
  return true;
}

let isGood = true;
for (let seed = Number(args.from); seed <= Number(args.to); seed++) {isGood = await run(seed) && isGood;}
stopEngines();
process.exitCode = isGood ? 0 : 1;
