// Random histories: this package, Spark and hudi-rs change one table in turn, and a plain list of rows says what it should hold.
// usage: node histories.mjs [--from 1] [--to 20] [--steps 12] [--engines spark,hudi-rs] [--parallel 2] [--repeats]
// With --repeats many rows share their key. This package then does all the writes, and the others read.
import { mkdirSync, rmSync } from 'node:fs';
import { parseArgs } from 'node:util';
import { createTable, openTable, s } from '../dist/index.js';
import { ask, stopEngines, work } from './engines.mjs';
import { checkMetadata, hidesCommits } from './metadata-check.mjs';

const { values: args } = parseArgs({ options: {
  from: { type: 'string', default: '1' }, to: { type: 'string', default: '20' }, steps: { type: 'string', default: '12' },
  engines: { type: 'string', default: 'spark,hudi-rs' }, parallel: { type: 'string', default: '2' }, repeats: { type: 'boolean', default: false },
} });
const schema = s.struct({ id: s.string(), city: s.string(), n: s.integer().nullable(), fare: s.double(), ts: s.long(), note: s.string().nullable() });
const columns = [['id', 'string', false], ['city', 'string', false], ['n', 'int', true], ['fare', 'double', false], ['ts', 'long', false], ['note', 'string', true]];

/** Numbers that are the same in every run. */
function dice(seed) {
  let state = seed * 2_654_435_761 >>> 0 || 1;
  const roll = (sides) => {
    state = (state ^ state << 13) >>> 0;
    state ^= state >>> 17;
    state = (state ^ state << 5) >>> 0;
    return state % sides;
  };
  return { roll, pick: (list) => list[roll(list.length)] };
}

const text = (rows) => rows.map((row) => JSON.stringify([row.id, row.city, row.n ?? null, Number(row.fare), Number(row.ts), row.note ?? null])).sort();

class History {
  constructor(seed) {
    this.seed = seed;
    this.path = `${work}/histories/${seed}`;
    this.rows = [];
    this.log = [];
    this.states = [];
    this.savepoints = new Set();
    // Hudi keeps deletes in the logs, and an older row does not bring back such a key. Other engines leave these keys alone.
    this.deleted = new Set();
    this.serial = 0;
    const { roll, pick } = Object.assign(this, dice(seed));
    const config = this.config = {
      version: pick([9, 9, 8]), type: pick(['copy-on-write', 'merge-on-read']), isPartitioned: roll(3) > 0, order: pick(['ts', 'ts', undefined]), cdc: roll(3) === 0,
      index: args.repeats ? 'none' : pick(['none', 'none', 'record', 'global', 'bloom', 'bucket']),
    };
    this.isGlobal = !config.isPartitioned || config.index === 'record' || config.index === 'global';
    this.settings = {
      ...pick([{}, { 'hoodie.parquet.small.file.limit': 0 }, { 'hoodie.parquet.max.file.size': 20_000 }]),
      ...pick([{}, {
        'hoodie.keep.min.commits': 3, 'hoodie.keep.max.commits': 5, 'hoodie.clean.commits.retained': 2, 'hoodie.metadata.compact.max.delta.commits': 2, 'hoodie.timeline.compaction.batch.size': 2,
      }]),
      ...{
        none: {}, record: {}, global: { 'hoodie.index.type': 'GLOBAL_SIMPLE' }, bloom: { 'hoodie.index.type': 'BLOOM', 'hoodie.metadata.index.bloom.filter.enable': true },
        bucket: { 'hoodie.index.type': 'BUCKET', 'hoodie.bucket.index.num.buckets': 4 },
      }[config.index],
    };
    // hudi-rs refuses tables with Bloom filters in the metadata table, and does not know buckets.
    this.readers = args.engines.split(',').filter((name) => name && !(name === 'hudi-rs' && ['bloom', 'bucket'].includes(config.index)));
    this.writers = args.repeats ? [] : this.readers;
  }

  isSame(left, right) {return left.id === right.id && (this.isGlobal || left.city === right.city);}

  wins(older, newer) {return this.config.order === undefined || newer.ts >= older.ts;}

  row(id = `k${this.roll(24)}`) {
    const { roll, pick } = this;
    return { id, city: pick(['x', 'y', 'z']), n: roll(4) === 0 ? null : roll(100), fare: roll(1000) / 4, ts: roll(6), note: pick([null, '', 'ü', 'longer text']) };
  }

  some(most, id) {return Array.from({ length: 1 + this.roll(most) }, () => this.row(id?.()));}

  fresh(most) {return this.some(most, () => args.repeats ? undefined : `n${this.serial++}`);}

  /** What an upsert does to the list of rows. */
  put(given) {
    const latest = [];
    for (const row of given) {
      const at = latest.findIndex((one) => this.isSame(one, row));
      if (at < 0) {latest.push(row);} else if (this.wins(latest[at], row)) {latest[at] = row;}
    }
    for (const row of latest) {
      if (this.rows.some((one) => this.isSame(one, row))) {
        this.rows = this.rows.map((one) => this.isSame(one, row) && this.wins(one, row) ? row : one);
      } else {this.rows.push(row);}
    }
  }

  own() {
    const { config, settings, roll, pick } = this;
    const change = (run) => async () => {this.table = await run(this.table);};
    const operations = {
      append: change(async (table) => {
        const rows = this.fresh(8);
        const next = await table.append(rows, settings);
        this.rows.push(...rows);
        return next;
      }),
      upsert: change(async (table) => {
        const rows = this.some(20);
        const next = await table.upsert(rows, settings);
        this.put(rows);
        return next;
      }),
      update: change(async (table) => {
        const [city, up] = [pick(['x', 'y', 'z']), roll(5) - 2];
        const next = await table.update({ ...settings, where: `city = '${city}' and fare < 200`, values: ({ ts }) => ({ ts: ts + BigInt(up), note: 'updated' }) });
        this.rows = this.rows.map((row) => row.city === city && row.fare < 200 ? { ...row, ts: row.ts + up, note: 'updated' } : row);
        return next;
      }),
      delete: change(async (table) => {
        const most = roll(80);
        const next = await table.delete({ ...settings, where: pick([`fare < ${most}`, ({ fare }) => fare < most]) });
        this.rows = this.rows.filter(({ fare }) => fare >= most);
        return next;
      }),
      deleteKeys: change(async (table) => {
        const keys = this.some(5).map(({ id }) => id);
        const next = await table.delete({ ...settings, keys });
        this.rows = this.rows.filter(({ id }) => !keys.includes(id));
        return next;
      }),
      overwrite: change(async (table) => {
        const rows = this.fresh(5);
        const next = await table.overwrite(rows, { ...settings, partitions: 'written' });
        this.rows = [...this.rows.filter(({ city }) => config.isPartitioned && !rows.some((row) => row.city === city)), ...rows];
        return next;
      }),
      clean: change((table) => table.clean({ ...settings, ...pick([{ retainCommits: 1 + roll(3) }, { retainVersions: 1 + roll(2) }]) })),
      savepoint: change(async (table) => {
        if (!table.instant || this.savepoints.has(table.instant)) {return table;}
        this.savepoints.add(table.instant);
        return table.savepoint();
      }),
      restore: change(async (table) => {
        const target = pick(this.states.filter(({ instant }) => this.savepoints.has(instant)));
        if (!target || [...this.savepoints].some((instant) => instant > target.instant)) {return table;}
        const next = await table.restore(target.instant, settings);
        this.rows = target.rows;
        this.deleted = new Set(target.deleted);
        this.states = this.states.filter(({ instant }) => instant <= target.instant);
        return next;
      }),
    };
    if (config.type === 'merge-on-read') {operations.compact = change((table) => table.compact(settings));}
    if (config.index !== 'bucket') {
      operations.cluster = change((table) => table.cluster({ ...settings, ...pick([{}, { by: 'fare' }, { by: ['city', 'ts'], layout: pick(['linear', 'z-order', 'hilbert']) }]) }));
    }
    return operations;
  }

  others(name) {
    const send = async (op, rows) => {
      await ask(name, { op, path: this.path, columns, rows, ...name === 'spark' && { options: this.sparkOptions() } });
      this.table = await this.table.latest();
    };
    // hudi-rs looks for a key in all partitions.
    const usable = (rows) => rows.filter((row, index) => !this.deleted.has(row.id) && (this.isGlobal ||
      ![...this.rows, ...rows.slice(0, index)].some(({ id, city }) => id === row.id && city !== row.city)));
    const upsert = async () => {
      const rows = [...new Map(usable(this.some(20)).map((row) => [row.id, row])).values()];
      if (rows.length === 0) {return;}
      await send('upsert', rows);
      this.put(rows);
    };
    const append = async () => {
      const rows = this.fresh(6);
      await send(name === 'spark' ? 'insert' : 'append', rows);
      this.rows.push(...rows);
    };
    if (name !== 'spark') {return { upsert, append };}
    const remove = async () => {
      const rows = this.rows.filter(() => this.roll(4) === 0);
      if (rows.length === 0) {return;}
      await send('delete', rows);
      this.rows = this.rows.filter((row) => !rows.some((one) => this.isSame(one, row)));
    };
    return { upsert, append, delete: remove };
  }

  sparkOptions() {
    const { config, settings, savepoints } = this;
    return {
      'hoodie.table.name': String(this.seed), 'hoodie.datasource.write.recordkey.field': 'id', 'hoodie.datasource.write.table.type': config.type.replaceAll('-', '_').toUpperCase(),
      'hoodie.write.table.version': String(config.version), 'hoodie.write.auto.upgrade': 'false', 'hoodie.upsert.shuffle.parallelism': '2', 'hoodie.insert.shuffle.parallelism': '2',
      ...Object.fromEntries(Object.entries(settings).map(([name, value]) => [name, String(value)])),
      ...config.order && { 'hoodie.datasource.write.precombine.field': config.order },
      ...config.isPartitioned && { 'hoodie.datasource.write.partitionpath.field': 'city' },
      ...config.cdc && { 'hoodie.table.cdc.enabled': 'true' },
      ...config.index === 'record' && {
        'hoodie.metadata.global.record.level.index.enable': 'true', 'hoodie.index.type': 'RECORD_INDEX', 'hoodie.record.index.update.partition.path': 'true',
      },
      // A clean by Spark takes whole partitions, also those that a savepoint needs.
      ...savepoints.size > 0 && { 'hoodie.clean.automatic': 'false' },
    };
  }

  same(what, found, rows = this.rows) {
    const [got, wanted] = [text(found), text(rows)];
    if (String(got) === String(wanted)) {return;}
    const minus = (left, right) => left.filter((row) => !right.includes(row)).slice(0, 5).join(' ') || 'none';
    throw new Error(`${what}: ${got.length} rows instead of ${wanted.length}\n  too many: ${minus(got, wanted)}\n  missing: ${minus(wanted, got)}`);
  }

  async check(isLast) {
    const { table, path, readers, roll } = this;
    this.same('this package', await table.read());
    this.same('without the metadata table', await (await openTable(path, { metadataTable: false })).read());
    const least = roll(250);
    this.same('a filter', await table.read({ where: `fare >= ${least} and city = 'x'` }), this.rows.filter(({ fare, city }) => fare >= least && city === 'x'));
    if (!args.repeats) {
      const keys = this.some(4).map(({ id }) => id);
      this.same('a look at keys', await table.getAll(keys), this.rows.filter(({ id }) => keys.includes(id)));
    }
    const wrong = await checkMetadata(path);
    if (wrong.length > 0) {throw new Error(wrong.join('\n  '));}
    for (const name of readers) {
      if ((isLast || roll(3) === 0) && !(name === 'hudi-rs' && await hidesCommits(path))) {this.same(name, await ask(name, { op: 'read', path }));}
    }
  }

  /** Every state that the table went through, and the changes from one to the next. */
  async checkPast() {
    const available = (error) => {if (error.code !== 'SNAPSHOT_UNAVAILABLE') {throw error;}};
    for (const { instant, rows } of this.states) {
      const then = await this.table.asOf(instant).then((table) => table.read()).catch(available);
      if (then) {this.same(`as of ${instant}`, then, rows);}
    }
    if (args.repeats) {return;}
    const replayed = new Map();
    const place = ({ id, city }) => `${this.config.isPartitioned && city} ${id}`;
    const read = async () => {
      for await (const { before, after } of this.table.changes()) {
        if (before) {replayed.delete(place(before));}
        if (after) {replayed.set(place(after), after);}
      }
      return true;
    };
    if (await read().catch(available)) {this.same('all changes', [...replayed.values()]);}
  }

  async run() {
    const { config, settings, path, pick } = this;
    rmSync(path, { recursive: true, force: true });
    mkdirSync(path, { recursive: true });
    try {
      this.table = await createTable(path, schema, {
        name: String(this.seed), tableVersion: config.version, type: config.type, recordKey: 'id', recordIndex: config.index === 'record', changeDataCapture: config.cdc,
        ...config.order && { orderingFields: config.order }, ...config.isPartitioned && { partitionBy: 'city' }, ...settings,
      });
      for (let step = 0; step < Number(args.steps); step++) {
        let engine = step === 0 ? 'own' : pick(['own', 'own', ...this.writers]);
        if (engine === 'hudi-rs' && await hidesCommits(path)) {engine = 'own';}
        const operations = engine === 'own' ? this.own() : this.others(engine);
        // Most rows change by upserts, so these come more often.
        const name = step === 0 ? 'upsert' : pick([...Object.keys(operations), 'upsert', 'upsert']);
        this.log.push(`${engine} ${name}`);
        const before = this.rows;
        await operations[name]();
        for (const { id } of before) {if (!this.rows.some((row) => row.id === id)) {this.deleted.add(id);}}
        await this.check(step === Number(args.steps) - 1);
        const { instant } = this.table;
        this.states = [...this.states.filter((state) => state.instant !== instant), { instant, rows: [...this.rows], deleted: [...this.deleted] }];
      }
      await this.checkPast();
      rmSync(path, { recursive: true });
      return true;
    } catch (error) {
      console.log(`history ${this.seed} ${JSON.stringify({ ...config, ...settings })}\n  ${this.log.join(', ')}\n  ${error.stack}`);
      return false;
    }
  }
}

const seeds = Array.from({ length: Number(args.to) - Number(args.from) + 1 }, (_, index) => Number(args.from) + index);
let good = 0;
let done = 0;
await Promise.all(Array.from({ length: Number(args.parallel) }, async () => {
  for (let seed = seeds.shift(); seed !== undefined; seed = seeds.shift()) {
    if (await new History(seed).run()) {good++;}
    done++;
  }
}));
stopEngines();
console.log(`${good} of ${done} histories give the same rows everywhere`);
process.exitCode = good === done ? 0 : 1;
