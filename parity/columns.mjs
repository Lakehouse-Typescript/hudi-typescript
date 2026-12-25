// Random changes of columns: this package and Spark add, drop, rename and widen the columns of one table, and write to it in between.
// usage: node columns.mjs [--from 1] [--to 20] [--steps 14] [--parallel 2]
import { mkdirSync, rmSync } from 'node:fs';
import { parseArgs } from 'node:util';
import { createTable, openTable, s } from '../dist/index.js';
import { dice } from './dice.mjs';
import { ask, stopEngines, work } from './engines.mjs';

const { values: args } = parseArgs({ options: {
  from: { type: 'string', default: '1' }, to: { type: 'string', default: '20' }, steps: { type: 'string', default: '14' }, parallel: { type: 'string', default: '2' },
} });

const day = (n) => new Date(n * 86_400_000).toISOString().slice(0, 10);
const decimalText = (value) => Number(value).toFixed(4);
const kinds = {
  int: { type: s.integer, sql: 'int', make: ({ roll }) => roll(200) - 100, to: { long: BigInt, double: Number, decimal: decimalText, string: String } },
  long: { type: s.long, sql: 'bigint', make: ({ roll }) => BigInt(roll(2000) - 1000) * 10n ** BigInt(roll(2) * 10), to: { double: Number, decimal: decimalText, string: String } },
  double: { type: s.double, sql: 'double', make: ({ roll }) => (roll(4000) - 2000) / 4, to: { decimal: decimalText, string: (value) => Number.isInteger(value) ? value.toFixed(1) : String(value) } },
  decimal: { type: () => s.decimal(20, 4), sql: 'decimal(20,4)', make: ({ roll }) => decimalText((roll(2000) - 1000) / 8), to: {} },
  string: { type: s.string, sql: 'string', make: ({ pick }) => pick(['', 'a', 'ü', '12', '-3', 'longer text']), to: {} },
  date: { type: s.date, sql: 'date', make: ({ roll }) => day(roll(20_000)), to: { string: String } },
};

const plain = (kind, value) => value === null || value === undefined ? null : kind === 'string' || kind === 'date' ? value : Number(value);
const compare = (left, right) => typeof left === 'string' ? Buffer.compare(Buffer.from(left), Buffer.from(right)) : left - right;

// Spark alone fails like this as well: drop two columns, change the type of a third one, and upsert into a merge-on-read table.
const sparkBug = /catalyst\.expressions\.MutableAny cannot be cast/;

class History {
  constructor(seed) {
    this.seed = seed;
    this.path = `${work}/columns/${seed}`;
    this.log = [];
    this.states = [];
    this.serial = 0;
    this.isChangedBySpark = false;
    const { roll, pick } = Object.assign(this, dice(seed));
    this.config = { version: pick([9, 9, 8]), type: pick(['copy-on-write', 'merge-on-read']), isPartitioned: roll(3) > 0 };
    this.settings = {
      ...pick([{}, { 'hoodie.parquet.small.file.limit': 0 }]),
      'hoodie.metadata.compact.max.delta.commits': pick([2, 3, 4, 10]),
      ...pick([{}, { 'hoodie.keep.min.commits': 3, 'hoodie.keep.max.commits': 5, 'hoodie.clean.commits.retained': 2 }]),
    };
    // Rows keep their values by the slot of a column, which stays when it gets another name.
    const fixed = (name, kind) => ({ slot: name, name, kind, isFixed: true });
    this.columns = [fixed('id', 'string'), fixed('city', 'string'), fixed('ts', 'long'), ...['int', 'double', 'string', 'date'].map((kind) => this.column(kind))];
    this.rows = new Map();
  }

  /** Spark brings old values back when a column gets the name of one that was dropped, so each name is new. */
  column(kind) {
    const name = `c${this.serial++}`;
    return { slot: name, name, kind, isFixed: false };
  }

  key({ id, city }) {return this.config.isPartitioned ? `${city} ${id}` : id;}

  row(id) {
    const values = this.columns.map(({ slot, kind, isFixed }) => [slot, !isFixed && this.roll(4) === 0 ? null : kinds[kind].make(this)]);
    return { ...Object.fromEntries(values), id, city: this.pick(['x', 'y', 'z']), ts: BigInt(this.roll(9)) };
  }

  some(most, id = () => `k${this.roll(24)}`) {
    const rows = Array.from({ length: 1 + this.roll(most) }, () => this.row(id()));
    return [...new Map(rows.map((row) => [this.key(row), row])).values()];
  }

  named(row) {return Object.fromEntries(this.columns.map(({ slot, name }) => [name, row[slot]]));}

  put(rows) {
    for (const row of rows) {
      const older = this.rows.get(this.key(row));
      if (!older || row.ts >= older.ts) {this.rows.set(this.key(row), row);}
    }
  }

  /** A change of the columns. `done` makes it in the list of columns and rows. */
  change(engine) {
    const free = this.columns.filter(({ isFixed }) => !isFixed);
    const one = this.pick(free);
    // Spark forgets the id of the newest column once that is dropped, gives it to a column of its own, and then fails to read older logs.
    const isNewest = one && Number(one.slot.slice(1)) === Math.max(...free.map(({ slot }) => Number(slot.slice(1))));
    // Files from before a change keep whole numbers, whose text has no fraction. Spark takes no decimals here, and fails to write after it
    // made text of dates.
    const sparkFails = (to) => engine === 'spark' && (to === 'decimal' || one.kind === 'date');
    const targets = Object.entries(one ? kinds[one.kind].to : {}).filter(([to]) => !(to === 'string' && one.wasWhole) && !sparkFails(to));
    const options = ['add', ...free.length > 2 && !isNewest ? ['drop'] : [], ...one ? ['rename'] : [], ...targets.length > 0 ? ['type', 'type', 'type'] : [], ...one && engine === 'own' ? ['move'] : []];
    switch (this.pick(options)) {
      case 'add': {
        const column = this.column(this.pick(Object.keys(kinds)));
        return {
          own: (table) => table.addColumns({ [column.name]: kinds[column.kind].type().nullable() }), sql: `add columns (${column.name} ${kinds[column.kind].sql})`,
          done: () => {this.columns.push(column);},
        };
      }
      case 'drop':
        return { own: (table) => table.dropColumn(one.name), sql: `drop column ${one.name}`, done: () => {this.columns = this.columns.filter((column) => column !== one);} };
      case 'rename': {
        const name = `c${this.serial++}`;
        return { own: (table) => table.renameColumn(one.name, name), sql: `rename column ${one.name} to ${name}`, done: () => {this.replace(one, { ...one, name });} };
      }
      case 'move':
        return { own: (table) => table.changeColumn(one.name, { position: 'first' }), sql: '', done: () => {this.columns = [one, ...this.columns.filter((column) => column !== one)];} };
      default: {
        const [kind, convert] = this.pick(targets);
        return {
          own: (table) => table.changeColumn(one.name, { type: kinds[kind].type() }), sql: `alter column ${one.name} type ${kinds[kind].sql}`,
          done: () => {
            this.replace(one, { ...one, kind, isWider: true, wasWhole: one.wasWhole || kind === 'double' || kind === 'decimal' });
            this.rows = new Map(Array.from(this.rows, ([key, row]) => [key, { ...row, [one.slot]: row[one.slot] === null || row[one.slot] === undefined ? null : convert(row[one.slot]) }]));
          },
        };
      }
    }
  }

  replace(older, newer) {this.columns = this.columns.map((column) => column === older ? newer : column);}

  own() {
    const { settings } = this;
    const run = (change) => async () => {this.table = await change(this.table);};
    const change = async () => {
      const { own, sql, done } = this.change('own');
      this.table = await own(this.table);
      done();
      return sql;
    };
    return {
      change, change2: change, change3: change,
      append: run(async (table) => {
        const rows = this.some(6, () => `n${this.serial++}`);
        const next = await table.append(rows.map((row) => this.named(row)), settings);
        this.put(rows);
        return next;
      }),
      upsert: run(async (table) => {
        const rows = this.some(10);
        const next = await table.upsert(rows.map((row) => this.named(row)), settings);
        this.put(rows);
        return next;
      }),
      delete: run(async (table) => {
        const keys = this.some(4).map(({ id }) => id);
        const next = await table.delete({ ...settings, keys });
        for (const [key, { id }] of this.rows) {if (keys.includes(id)) {this.rows.delete(key);}}
        return next;
      }),
      clean: run((table) => table.clean({ ...settings, retainCommits: 2 })),
      cluster: run((table) => table.cluster(settings)),
      ...this.config.type === 'merge-on-read' && { compact: run((table) => table.compact(settings)) },
    };
  }

  spark() {
    const { config, path, seed } = this;
    const options = {
      'hoodie.schema.on.read.enable': 'true', 'hoodie.table.name': String(seed), 'hoodie.datasource.write.recordkey.field': 'id', 'hoodie.datasource.write.precombine.field': 'ts',
      'hoodie.datasource.write.table.type': config.type.replaceAll('-', '_').toUpperCase(), 'hoodie.write.table.version': String(config.version), 'hoodie.write.auto.upgrade': 'false',
      'hoodie.upsert.shuffle.parallelism': '2', 'hoodie.insert.shuffle.parallelism': '2', ...config.isPartitioned && { 'hoodie.datasource.write.partitionpath.field': 'city' },
      ...Object.fromEntries(Object.entries(this.settings).map(([name, value]) => [name, String(value)])),
    };
    const write = async (op, rows) => {
      const columns = this.columns.map(({ name, kind, isFixed }) => [name, kinds[kind].sql, !isFixed]);
      const plainRows = rows.map((row) => Object.fromEntries(this.columns.map(({ slot, name, kind }) => [name, plain(kind, row[slot])])));
      await ask('spark', { op, path, columns, rows: plainRows, options });
      this.put(rows);
    };
    const change = async () => {
      const { sql, done } = this.change('spark');
      await ask('spark', { op: 'alter', path, change: sql, options: { 'hoodie.schema.on.read.enable': 'true', 'hoodie.datasource.write.schema.allow.auto.evolution.column.drop': 'true' } });
      this.isChangedBySpark = true;
      done();
      return sql;
    };
    return { upsert: () => write('upsert', this.some(10)), upsert2: () => write('upsert', this.some(10)), insert: () => write('insert', this.some(6, () => `n${this.serial++}`)), change };
  }

  text(rows, columns = this.columns) {
    return rows.map((row) => JSON.stringify(columns.map(({ name, kind }) => plain(kind, row[name])))).sort();
  }

  same(what, found, rows, columns = this.columns) {
    const wanted = rows.map((row) => JSON.stringify(columns.map(({ slot, kind }) => plain(kind, row[slot])))).sort();
    const got = this.text(found, columns);
    if (String(got) === String(wanted)) {return;}
    const minus = (left, right) => left.filter((row) => !right.includes(row)).slice(0, 5).join(' ') || 'none';
    throw new Error(`${what}: ${got.length} rows instead of ${wanted.length}\n  too many: ${minus(got, wanted)}\n  missing: ${minus(wanted, got)}`);
  }

  filter(rows, columns) {
    const { slot, name, kind } = this.pick(columns);
    const known = rows.map((row) => plain(kind, row[slot])).filter((value) => value !== null);
    if (known.length === 0 || this.roll(6) === 0) {return { where: `${name} is null`, sql: `${name} is null`, test: (row) => plain(kind, row[slot]) === null };}
    const [op, holds] = this.pick([['=', (order) => order === 0], ['<', (order) => order < 0], ['>=', (order) => order >= 0]]);
    const value = this.pick(known);
    const literal = typeof value === 'string' ? `'${value}'` : String(value);
    return {
      where: `${name} ${op} ${literal}`, sql: `${name} ${op} ${kind === 'date' ? 'date ' : ''}${literal}`,
      test: (row) => plain(kind, row[slot]) !== null && holds(compare(plain(kind, row[slot]), value)),
    };
  }

  async check(isLast) {
    const { table, path } = this;
    const rows = [...this.rows.values()];
    const names = table.schema.fields.map(({ name }) => name);
    if (String(names) !== String(this.columns.map(({ name }) => name))) {throw new Error(`the columns are ${names}`);}
    this.same('this package', await table.read(), rows);
    this.same('without the metadata table', await (await openTable(path, { metadataTable: false })).read(), rows);
    for (let count = 0; count < 4; count++) {
      const { where, test } = this.filter(rows, this.columns);
      this.same(`this package where ${where}`, await table.read({ where }), rows.filter(test));
    }
    if (!isLast && this.roll(2) > 0) {return;}
    const options = { 'hoodie.schema.on.read.enable': 'true' };
    this.same('spark', await ask('spark', { op: 'read', path, options }), rows);
    // Spark loses rows of columns that it renamed itself when it skips files.
    const skipping = { ...options, 'hoodie.metadata.enable': 'true', 'hoodie.enable.data.skipping': String(!this.isChangedBySpark) };
    for (const columns of [this.columns, ...this.columns.filter(({ isWider }) => isWider).map((column) => [column])]) {
      const { sql, test } = this.filter(rows, columns);
      this.same(`spark where ${sql}`, await ask('spark', { op: 'read', path, where: sql, options: skipping }), rows.filter(test));
    }
  }

  async run() {
    const { config, settings, path, pick } = this;
    rmSync(path, { recursive: true, force: true });
    mkdirSync(path, { recursive: true });
    try {
      const fields = this.columns.map(({ name, kind, isFixed }) => [name, isFixed ? kinds[kind].type() : kinds[kind].type().nullable()]);
      this.table = await createTable(path, s.struct(Object.fromEntries(fields)), {
        name: String(this.seed), tableVersion: config.version, type: config.type, recordKey: 'id', orderingFields: 'ts', ...config.isPartitioned && { partitionBy: 'city' }, ...settings,
      });
      for (let step = 0; step < Number(args.steps); step++) {
        const engine = step === 0 ? 'own' : pick(['own', 'own', 'spark']);
        const operations = engine === 'own' ? this.own() : this.spark();
        const name = step === 0 ? 'upsert' : pick(Object.keys(operations));
        this.log.push(`${engine} ${name}`);
        const detail = await operations[name]();
        if (detail) {this.log.push(`(${detail})`);}
        this.table = await this.table.latest();
        await this.check(step === Number(args.steps) - 1);
        const { instant } = this.table;
        this.states = [...this.states.filter((state) => state.instant !== instant), { instant, rows: [...this.rows.values()], columns: this.columns }];
      }
      for (const { instant, rows, columns } of this.states) {
        const then = await this.table.asOf(instant).then((table) => table.read()).catch((error) => {if (error.code !== 'SNAPSHOT_UNAVAILABLE') {throw error;}});
        if (then) {this.same(`as of ${instant}`, then, rows, columns);}
      }
      rmSync(path, { recursive: true });
      return true;
    } catch (error) {
      if (sparkBug.test(error.message)) {return 'stopped';}
      console.log(`history ${this.seed} ${JSON.stringify({ ...config, ...settings })}\n  ${this.log.join(', ')}\n  ${error.stack}`);
      return false;
    }
  }
}

const seeds = Array.from({ length: Number(args.to) - Number(args.from) + 1 }, (_, index) => Number(args.from) + index);
let good = 0;
let stopped = 0;
let done = 0;
await Promise.all(Array.from({ length: Number(args.parallel) }, async () => {
  for (let seed = seeds.shift(); seed !== undefined; seed = seeds.shift()) {
    const result = await new History(seed).run();
    if (result === 'stopped') {stopped++;} else if (result) {good++;}
    done++;
  }
}));
stopEngines();
const early = stopped > 0 ? `, and ${stopped} up to a step where Spark cannot read its own log` : '';
console.log(`${good} of ${done} histories with changed columns give the same rows everywhere${early}`);
process.exitCode = good + stopped === done ? 0 : 1;
