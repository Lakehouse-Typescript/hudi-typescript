// Reads the tables that Hudi and hudi-rs ship as test data, and compares the rows with those that Spark read from them (see setup.sh).
// usage: node tables.mjs [part of a name]
import { existsSync, readFileSync } from 'node:fs';
import { openTable } from '../dist/index.js';
import { work } from './engines.mjs';

const corpus = `${work}/corpus`;
const [filter = ''] = process.argv.slice(2);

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

let same = 0;
const others = [];
for (const { id, path, version, type } of JSON.parse(readFileSync(`${corpus}/index.json`, 'utf8'))) {
  if (!id.includes(filter) || version > 9) {continue;}
  for (const [mode, file] of type === 'MERGE_ON_READ' ? [['snapshot', 'snapshot'], ['read-optimized', 'read_optimized']] : [['snapshot', 'snapshot']]) {
    const answers = `${corpus}/answers/${id}/${file}.jsonl`;
    const name = `${id} (version ${version}, ${mode})`;
    if (!existsSync(answers)) {others.push(`${name}: Spark cannot read it`); continue;}
    try {
      const table = await openTable(`${corpus}/${path}`);
      const fields = table.schema.fields;
      const lines = readFileSync(answers, 'utf8').split('\n').slice(0, -1).map(parse);
      const print = (row) => fields.map((field) => `${field.name}=${show(row[field.name], field.type)}`).join(' ');
      const [own, wanted] = [(await table.read({ mode })).map(print).sort(), lines.map(print).sort()];
      if (String(own) === String(wanted)) {same++;} else {
        others.push(`${name}: ${own.length} and ${wanted.length} rows\n  this package  ${own.find((row) => !wanted.includes(row))}\n  Spark         ${wanted.find((row) => !own.includes(row))}`);
      }
    } catch (error) {others.push(`${name}: ${error.message}`);}
  }
}
console.log([`${same} reads give the same rows as in Spark. The others:`, ...others].join('\n'));
