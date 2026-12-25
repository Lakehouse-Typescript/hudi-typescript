// Reads the tables that Hudi and hudi-rs ship as test data, and compares the rows with those that Spark read from them (see setup.sh).
// usage: node tables.mjs [--times | --filters [--seed 7]] [part of a name]
import { existsSync, readdirSync, readFileSync } from 'node:fs';
import { parseArgs } from 'node:util';
import { openTable } from '../dist/index.js';
import { dice } from './dice.mjs';
import { work } from './engines.mjs';

const corpus = `${work}/corpus`;
const { values: args, positionals: [filter = ''] } = parseArgs({ allowPositionals: true, options: { times: { type: 'boolean' }, filters: { type: 'boolean' }, seed: { type: 'string', default: '7' } } });
const tables = JSON.parse(readFileSync(`${corpus}/index.json`, 'utf8')).filter(({ id, version }) => id.includes(filter) && version <= 9);

/** Numbers of Spark's JSON as text, since a long does not fit into a number. */
const parse = (line) => JSON.parse(line, (_, value, { source } = {}) => typeof value === 'number' ? { number: source } : value);
const pad = (value, length) => String(value).padStart(length, '0');
const base64 = (bytes) => Buffer.from(bytes).toString('base64');

function time(micros, zone) {
  const seconds = micros / 1_000_000n - (micros % 1_000_000n < 0n ? 1n : 0n);
  return `${new Date(Number(seconds) * 1000).toISOString().slice(0, 19)}.${pad(micros - seconds * 1_000_000n, 6)}${zone}`;
}

/** One text for equal values of both sides. */
function show(value, type) {
  if (value === null || value === undefined) {return 'null';}
  if (typeof value === 'object' && 'number' in value) {
    const { number } = value;
    return /[.eE]/u.test(number) ? String(type === 'float' ? Math.fround(Number(number)) : Number(number)) : number.replace(/^-0$/u, '0');
  }
  const kind = typeof type === 'string' ? type : type?.type;
  switch (kind) {
    case 'timestamp': case 'timestamp_millis': return typeof value === 'bigint' ? time(value, 'Z') : value;
    case 'timestamp_ntz': case 'timestamp_ntz_millis': return typeof value === 'bigint' ? time(value, '') : value;
    case 'decimal': return String(Number(value));
    case 'binary': case 'fixed': return value instanceof Uint8Array ? base64(value) : value;
    case 'array': return `[${value.map((item) => show(item, type.element)).join()}]`;
    case 'vector': return `[${Array.from(value, (item) => show(item, type.element ?? type.elementType)).join()}]`;
    // This package says where the bytes are, and Spark also in which way.
    case 'blob': return show(value.reference ? value.reference.path ?? value.reference.external_path : value.data);
    case 'map': return `{${(value instanceof Map ? [...value] : Object.entries(value)).map(([key, item]) => `${key}:${show(item, type.value)}`).sort().join()}}`;
    case 'struct': return `{${type.fields.map((field) => show(value[field.name], field.type)).join()}}`;
    default: break;
  }
  if (value instanceof Uint8Array) {return base64(value);}
  if (Array.isArray(value)) {return `[${value.map((item) => show(item)).join()}]`;}
  // A decimal in a variant.
  if (typeof value.unscaled === 'bigint') {return String(Number(value.unscaled) / 10 ** value.scale);}
  if (typeof value === 'object') {return `{${Object.entries(value).sort(([left], [right]) => left < right ? -1 : 1).map(([name, item]) => `${name}:${show(item)}`).join()}}`;}
  return Object.is(value, -0) ? '0' : String(value);
}

const printer = (fields) => (row) => fields.map((field) => `${field.name}=${show(row[field.name], field.type)}`).join(' ');

let same = 0;
const others = [];

/** Compares the rows of one read with a file of Spark's rows. */
async function compare(name, file, path, { asOf, ...options }) {
  try {
    const table = await openTable(path, asOf === undefined ? {} : { asOf });
    const print = printer(table.schema.fields);
    const lines = readFileSync(file, 'utf8').split('\n').slice(0, -1).map(parse);
    const [own, wanted] = [(await table.read(options)).map(print).sort(), lines.map(print).sort()];
    if (String(own) === String(wanted)) {same++;} else {
      others.push(`${name}: ${own.length} and ${wanted.length} rows\n  this package  ${own.find((row) => !wanted.includes(row))}\n  Spark         ${wanted.find((row) => !own.includes(row))}`);
    }
  } catch (error) {others.push(`${name}: ${error.message}`);}
}

async function compareSnapshots() {
  for (const { id, path, version, type } of tables) {
    for (const [mode, file] of type === 'MERGE_ON_READ' ? [['snapshot', 'snapshot'], ['read-optimized', 'read_optimized']] : [['snapshot', 'snapshot']]) {
      const answers = `${corpus}/answers/${id}/${file}.jsonl`;
      const name = `${id} (version ${version}, ${mode})`;
      if (existsSync(answers)) {await compare(name, answers, `${corpus}/${path}`, { mode });} else {others.push(`${name}: Spark cannot read it`);}
    }
  }
}

async function compareTimes() {
  for (const { id, path, version } of tables) {
    const folder = `${corpus}/times/${id}`;
    for (const file of existsSync(folder) ? readdirSync(folder).sort() : []) {
      const [, kind, from, to] = /^(asof|inc)_(\d+)_?(\d*)\.jsonl$/u.exec(file) ?? [];
      if (kind === undefined) {continue;}
      const options = kind === 'asof' ? { asOf: from } : { since: from === '000' ? 'earliest' : from, ...to !== '' && { until: to } };
      await compare(`${id} (version ${version}, ${JSON.stringify(options)})`, `${folder}/${file}`, `${corpus}/${path}`, options);
    }
  }
}

const ordered = new Set(['string', 'int', 'long', 'float', 'double', 'boolean', 'date', 'timestamp', 'timestamp_millis', 'timestamp_ntz', 'timestamp_ntz_millis', 'decimal']);
const order = (left, right, type) => {
  if (type?.type === 'decimal') {[left, right] = [left, right].map((text) => BigInt(text.replace('.', '')));}
  if (typeof left === 'string') {return Buffer.compare(Buffer.from(left), Buffer.from(right));}
  if (Number.isNaN(left) || Number.isNaN(right)) {return Number(Number.isNaN(left)) - Number(Number.isNaN(right));}
  return left < right ? -1 : Number(left > right);
};
const comparisons = { eq: (sign) => sign === 0, neq: (sign) => sign !== 0, lt: (sign) => sign < 0, lte: (sign) => sign <= 0, gt: (sign) => sign > 0, gte: (sign) => sign >= 0 };

/** What SQL makes of a condition, worked out apart from the package: true, false, or null for unknown. */
function holds(where, row, types) {
  if (where.op === 'and' || where.op === 'or') {
    const parts = where.predicates.map((part) => holds(part, row, types));
    const decisive = where.op === 'or';
    return parts.includes(decisive) ? decisive : parts.includes(null) ? null : !decisive;
  }
  if (where.op === 'not') {
    const inner = holds(where.predicate, row, types);
    return inner === null ? null : !inner;
  }
  const value = where.column.split('.').reduce((from, name) => from?.[name], row) ?? null;
  const type = types.get(where.column);
  if (where.op === 'is-null' || where.op === 'not-null') {return (value === null) === (where.op === 'is-null');}
  if (value === null) {return null;}
  if (where.op === 'starts-with') {return value.startsWith(where.value);}
  if (where.op === 'like') {return value.includes(where.value.slice(1, -1));}
  return where.op === 'in' ? where.values.some((one) => order(value, one, type) === 0) : comparisons[where.op](order(value, where.value, type));
}

async function compareFilters() {
  const { roll, pick } = dice(Number(args.seed));
  for (const { id, path } of tables) {
    let ways, rows;
    try {
      ways = await Promise.all([{}, { metadataTable: false }].map((options) => openTable(`${corpus}/${path}`, options)));
      rows = await ways[0].read();
    } catch (error) {
      others.push(`${id}: ${error.message}`);
      continue;
    }
    const { fields } = ways[0].schema;
    const print = printer(fields);
    const leaves = (list, prefix) => list.flatMap(({ name, type }) => type?.type === 'struct' ? leaves(type.fields, `${prefix}${name}.`) : ordered.has(type?.type ?? type) ? [[`${prefix}${name}`, type]] : []);
    const types = new Map(leaves(fields, ''));
    const columns = [...types.keys()];
    if (rows.length === 0 || columns.length === 0) {continue;}
    const leaf = () => {
      const column = pick(columns);
      const [value, other] = [pick(rows), pick(rows)].map((row) => column.split('.').reduce((from, name) => from?.[name], row) ?? null);
      if (value === null || roll(12) === 0) {return { column, op: pick(['is-null', 'not-null']) };}
      if (types.get(column) === 'string' && roll(5) === 0 && !/[%_\\]/u.test(value)) {
        return roll(2) ? { column, op: 'starts-with', value: value.slice(0, 1 + roll(value.length)) } : { column, op: 'like', value: `%${value.slice(roll(value.length))}%` };
      }
      return other !== null && roll(8) === 0 ? { column, op: 'in', values: [value, other] } : { column, op: pick(['eq', 'eq', ...Object.keys(comparisons)]), value };
    };
    for (let count = 0; count < 40; count++) {
      let where = roll(3) === 0 ? { op: pick(['and', 'or']), predicates: [leaf(), leaf()] } : leaf();
      if (roll(6) === 0) {where = { op: 'not', predicate: where };}
      const wanted = rows.filter((row) => holds(where, row, types) === true).map(print).sort();
      for (const [index, table] of ways.entries()) {
        const own = await table.read({ where }).then((found) => found.map(print).sort(), (error) => [error.message]);
        if (String(own) === String(wanted)) {same++;} else {
          const text = JSON.stringify(where, (_, value) => typeof value === 'bigint' ? String(value) : value);
          others.push(`${id}, ${index === 0 ? 'with' : 'without'} the metadata table, ${text}: ${own.length} and ${wanted.length} rows\n  ${own.find((row) => !wanted.includes(row))}\n  ${wanted.find((row) => !own.includes(row))}`);
        }
      }
    }
  }
}

await (args.times ? compareTimes() : args.filters ? compareFilters() : compareSnapshots());
console.log([`${same} reads give the same rows as ${args.filters ? 'a full read that is filtered afterwards' : 'in Spark'}. The others:`, ...others].join('\n'));
