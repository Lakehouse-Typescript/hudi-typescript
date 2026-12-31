import { corrupt, invalid, UnsupportedHudiFeatureError } from './errors.js';
import { columnPath, valueAt } from './ordering.js';
import type { ColumnPath } from './ordering.js';
import { escapePartition, NULL_PARTITION } from './partition-path.js';
import type { HudiField, HudiType } from './schema.js';
import { kindOf } from './schema.js';
import { parsePartitionColumns } from './table-config.js';
import type { KeyGeneratorKind, PartitionColumn, TableConfig } from './table-config.js';
import { toHex } from './text.js';
import { dateFormatter, dateParser } from './time-format.js';
import type { Zone } from './time-format.js';
import { decimalLimit, floorDiv, formatDate, javaNumber, parseDate, parseDecimal } from './values.js';

type Columns = readonly ArrayLike<unknown>[];
/** A setting of the writer, of the table or of Hudi's defaults, in this order. */
export type Setting = (key: string) => string | undefined;

/** @internal The generator that Hudi picks for key and partition columns when none is set. */
export function inferKeyGenerator(keys: number, partition: readonly PartitionColumn[]): KeyGeneratorKind {
  const [first] = partition;
  if (!first) {return 'non-partitioned';}
  if (first.type !== undefined) {return 'custom';}
  return partition.length > 1 || keys > 1 ? 'complex' : 'simple';
}

/** A decimal as Java's `BigDecimal.toString` prints it: very small numbers get an exponent. */
function javaDecimal(unscaled: bigint, scale: number): string {
  const negative = unscaled < 0n;
  const digits = String(negative ? -unscaled : unscaled);
  const exponent = digits.length - 1 - scale;
  let text: string;
  if (scale === 0) {text = digits;}
  else if (exponent >= -6) {
    const padded = digits.padStart(scale + 1, '0');
    text = `${padded.slice(0, -scale)}.${padded.slice(-scale)}`;
  } else {text = `${digits.length > 1 ? `${digits[0]}.${digits.slice(1)}` : digits}E${exponent}`;}
  return negative ? `-${text}` : text;
}

/** A timestamp as `java.sql.Timestamp` prints it, for tables that ask for readable timestamps in keys. */
const timestampText = dateFormatter('yyyy-MM-dd HH:mm:ss');

function sqlTimestamp(ms: number): string {
  const fraction = String(((ms % 1000) + 1000) % 1000).padStart(3, '0').replace(/0{1,2}$/u, '');
  return `${timestampText(Math.floor(ms / 1000) * 1000, undefined)}.${fraction}`;
}

/** The text that a value has in keys and folder names. */
export function keyText(type: HudiType, name: string, readableTimestamps = false): (value: unknown) => string {
  if (typeof type === 'object' && type.type === 'decimal') {
    const { scale } = type;
    return (value) => javaDecimal(value as bigint, scale);
  }
  switch (kindOf(type)) {
    case 'string': case 'uuid': case 'enum': return (value) => value as string;
    case 'float': return (value) => javaNumber(value as number, true);
    case 'double': return (value) => javaNumber(value as number);
    case 'date': return (value) => formatDate(value as number);
    case 'binary': case 'fixed': return (value) => toHex(value as Uint8Array);
    case 'timestamp': return readableTimestamps ? (value) => sqlTimestamp(Number(floorDiv(value as bigint, 1000n))) : String;
    case 'timestamp_millis': return readableTimestamps ? (value) => sqlTimestamp(Number(value)) : String;
    case 'boolean': case 'int': case 'long': case 'timestamp_ntz': case 'timestamp_ntz_millis': case 'time_millis': case 'time_micros': return String;
    default: throw new UnsupportedHudiFeatureError(`Column ${name} cannot be part of a key, because of its type ${kindOf(type)}`);
  }
}

const timePrefix = 'hoodie.keygen.timebased.';
const units: Readonly<Record<string, bigint>> = {
  NANOSECONDS: 1n, MICROSECONDS: 1000n, MILLISECONDS: 1_000_000n, SECONDS: 1_000_000_000n, MINUTES: 60_000_000_000n, HOURS: 3_600_000_000_000n,
  DAYS: 86_400_000_000_000n,
};

/** Compiles the generator that turns a time into a folder name by a date pattern. */
function timePartition(setting: Setting, type: HudiType, name: string): (value: unknown) => string {
  const get = (key: string): string => setting(`${timePrefix}${key}`) ?? setting(`hoodie.deltastreamer.keygen.timebased.${key}`) ?? '';
  const kind = get('timestamp.type');
  const outputPattern = get('output.dateformat');
  if (!kind || !outputPattern) {throw invalid(`A timestamp key generator needs ${timePrefix}timestamp.type and ${timePrefix}output.dateformat`);}
  const zoneOf = (key: string): Zone => (get('timezone') || get(key)).trim() || undefined;
  const [inputZone, outputZone] = [zoneOf('input.timezone'), zoneOf('output.timezone')];
  const print = dateFormatter(outputPattern);
  const isText = kind === 'DATE_STRING' || kind === 'MIXED';
  let unit: bigint | undefined;
  switch (kind) {
    case 'DATE_STRING': case 'MIXED': break;
    case 'EPOCHMILLISECONDS': unit = units.MILLISECONDS; break;
    case 'EPOCHMICROSECONDS': unit = units.MICROSECONDS; break;
    case 'UNIX_TIMESTAMP': unit = units.SECONDS; break;
    case 'SCALAR': unit = units[(get('timestamp.scalar.time.unit') || 'SECONDS').toUpperCase()]; break;
    default: throw invalid(`Unknown ${timePrefix}timestamp.type ${kind}`);
  }
  if (!isText && unit === undefined) {throw invalid(`Unknown ${timePrefix}timestamp.scalar.time.unit ${get('timestamp.scalar.time.unit')}`);}
  const fromNumber = (value: bigint): string => {
    if (unit === undefined) {throw invalid(`Column ${name} takes a date text for its partition, not ${value}`);}
    return print(Number(value * unit / 1_000_000n), outputZone);
  };
  if (['string', 'enum', 'uuid'].includes(kindOf(type))) {
    if (!isText) {throw invalid(`Partition column ${name} is text, which needs ${timePrefix}timestamp.type=DATE_STRING`);}
    const patterns = get('input.dateformat').split(new RegExp(get('input.dateformat.list.delimiter.regex').trim() || ',', 'u')).map((part) => part.trim());
    if (!patterns[0]) {throw invalid(`${timePrefix}timestamp.type=${kind} needs ${timePrefix}input.dateformat`);}
    const parsers = patterns.map(dateParser);
    const missing = dateFormatter(patterns[0])(1, inputZone ?? outputZone ?? 'UTC');
    return (value) => {
      const text = (value ?? missing) as string;
      for (const parse of parsers) {
        const parsed = parse(text, inputZone);
        if (!parsed) {continue;}
        // Without an output zone the folder is named in the zone of the text itself.
        const own = parsed.offset === undefined ? undefined : `${parsed.offset < 0 ? '-' : '+'}${String(Math.floor(Math.abs(parsed.offset) / 60)).padStart(2, '0')}:${String(Math.abs(parsed.offset) % 60).padStart(2, '0')}`;
        return print(parsed.ms, outputZone ?? inputZone ?? own);
      }
      throw invalid(`Column ${name} has ${JSON.stringify(text)}, which does not match ${patterns.join(' or ')}`);
    };
  }
  const toWhole = (value: unknown): bigint => {
    if (typeof value === 'number') {return BigInt(Math.trunc(value));}
    return typeof type === 'object' && type.type === 'decimal' ? (value as bigint) / 10n ** BigInt(type.scale) : value as bigint;
  };
  return (value) => fromNumber(value === null || value === undefined ? 1n : toWhole(value));
}

const breakingDash = /(?:^|-)\.{0,2}(?=-|$)/u;

/** @internal Rejects folder names that would leave the table or could not be read back. */
export function checkPartitionPath(path: string): void {
  if (path !== '' && path.split('/').some((part) => part === '' || part === '.' || part === '..' || part === '.hoodie')) {
    throw invalid(`${JSON.stringify(path)} cannot be a partition. Set hoodie.datasource.write.partitionpath.urlencode for values with slashes`);
  }
}

/** Computes the record keys and partitions of rows, given as columns. */
export interface KeyGenerator {
  /** Undefined for tables without key columns, whose rows get generated keys. */
  readonly key: ((columns: Columns, row: number) => string) | undefined;
  readonly partition: (columns: Columns, row: number) => string;
}

function pathOf(columns: readonly HudiField[], name: string, what: string): ColumnPath {
  const path = columnPath(columns, name);
  if (!path) {throw invalid(`${what} column ${name} is not in the schema`);}
  return path;
}

function reader(path: ColumnPath): (columns: Columns, row: number) => unknown {
  const { slot, path: steps } = path;
  if (steps.length === 0) {return (columns, row) => (columns[slot] as ArrayLike<unknown>)[row];}
  const inner = { ...path, slot: 0 };
  return (columns, row) => valueAt([(columns[slot] as ArrayLike<unknown>)[row]], inner);
}

const parseKeyTimestamp = dateParser('yyyy-MM-dd HH:mm:ss.SSS');

// A separator inside a string can move a whole sequence of typed key fields.
// Only count another split if each intervening value has its canonical wire text.
function validKeyText({ type, nullable }: ColumnPath, text: string, readable: boolean): boolean {
  if (text === '__null__') {return nullable;}
  if (text === '__empty__') {return type === 'binary';}
  if (typeof type === 'object') {
    if (type.type === 'fixed') {return text.length === type.size * 2 && /^[\da-f]+$/u.test(text);}
    if (type.type === 'enum') {return type.symbols.includes(text);}
    if (type.type !== 'decimal' || text.length > type.precision + 16) {return false;}
    try {
      const value = parseDecimal(text, type.scale);
      const limit = decimalLimit(type.precision);
      return value > -limit && value < limit && javaDecimal(value, type.scale) === text;
    } catch {return false;}
  }
  switch (type) {
    case 'binary': return text.length % 2 === 0 && /^[\da-f]+$/u.test(text);
    case 'uuid': return /^[\da-f]{8}-(?:[\da-f]{4}-){3}[\da-f]{12}$/iu.test(text);
    case 'boolean': return text === 'true' || text === 'false';
    case 'float': case 'double': return javaNumber(type === 'float' ? Math.fround(Number(text)) : Number(text), type === 'float') === text;
    case 'date':
      try {return formatDate(parseDate(text)) === text;} catch {return false;}
    case 'timestamp': case 'timestamp_millis':
      if (readable) {
        const parsed = parseKeyTimestamp(text, undefined);
        return parsed !== undefined && sqlTimestamp(parsed.ms) === text;
      }
  }
  if (!/^(?:0|-?[1-9]\d{0,18})$/u.test(text)) {return false;}
  const value = BigInt(text);
  if (type === 'time_millis' || type === 'time_micros') {return value >= 0n && value < (type === 'time_millis' ? 86_400_000n : 86_400_000_000n);}
  return BigInt.asIntN(type === 'int' ? 32 : 64, value) === value;
}

interface KeyPart {
  name: string;
  path: ColumnPath;
  read: ReturnType<typeof reader>;
  text: ReturnType<typeof keyText>;
  checks: ((value: string) => boolean)[];
}

// Only a string can absorb a comma. Between two consecutive string fields
// the entire block of separators must therefore move together, into either
// string. Inspect those two values directly, without backtracking over keys.
function checkBoundaries(parts: KeyPart[], readable: boolean): void {
  let left: number | undefined;
  for (const [right, part] of parts.entries()) {
    if (part.path.type !== 'string') {continue;}
    if (left !== undefined) {
      const between = parts.slice(left + 1, right + 1);
      const marker = `,${between[0]?.name}:`;
      const rest = between.slice(1).map(({ name }, index) => ({ marker: `,${name}:`, path: (between[index] as KeyPart).path }));
      const ambiguous = (text: string, before: boolean): boolean => {
        // Empty strings have an explicit marker, so both outer values need text.
        candidate: for (let at = text.indexOf(marker, before ? 1 : 0); at !== -1; at = text.indexOf(marker, at + marker.length)) {
          let start = at + marker.length;
          for (const next of rest) {
            const end = text.indexOf(',', start);
            if (end < 0 || !text.startsWith(next.marker, end) || !validKeyText(next.path, text.slice(start, end), readable)) {continue candidate;}
            start = end + next.marker.length;
          }
          if (before || start < text.length) {return true;}
        }
        return false;
      };
      (parts[left] as KeyPart).checks.push((value) => ambiguous(value, true));
      part.checks.push((value) => ambiguous(value, false));
    }
    left = right;
  }
}

function compileKey(columns: readonly HudiField[], names: readonly string[], named: boolean, readable: boolean, input: boolean): KeyGenerator['key'] {
  if (names.length === 0) {return undefined;}
  const parts = names.map<KeyPart>((name) => {
    const path = pathOf(columns, name, 'Record key');
    return { name, path, read: reader(path), text: keyText(path.type, name, readable), checks: [] };
  });
  const [only] = parts;
  if (!named && only) {
    return (batch, row) => {
      const value = only.read(batch, row);
      const text = value === null || value === undefined ? '' : only.text(value);
      if (text === '') {throw invalid(`Row ${row} has no value in its record key column ${only.name}`);}
      return text;
    };
  }
  const composite = input && parts.length > 1;
  if (composite) {checkBoundaries(parts, readable);}
  return (batch, row) => {
    let result = '';
    let filled = false;
    for (const { name, read, text, checks } of parts) {
      const value = read(batch, row);
      let part = '__null__';
      if (value !== null && value !== undefined) {
        part = text(value);
        if (composite && (part === '__null__' || part === '__empty__' || (checks.length && part.includes(',') && checks.some((check) => check(part))))) {
          throw invalid(`Row ${row} has an ambiguous composite record key in column ${name}. Use a single encoded key for these values`);
        }
        if (part === '') {part = '__empty__';} else {filled = true;}
      }
      result += `${result && ','}${name}:${part}`;
    }
    if (!filled) {throw invalid(`Row ${row} has no value in any of its record key columns ${names.join(', ')}`);}
    return result;
  };
}

const PARTITION_COLUMNS = 'hoodie.datasource.write.partitionpath.field';
const LOGICAL_TIMES = 'hoodie.datasource.write.keygenerator.consistent.logical.timestamp.enabled';
const negativeZero = Symbol('-0');

/** @internal A map key for a partition and a record key. Both can contain the same separators. */
export function partitionKey(partition: string, key: string): string {
  return `${partition.length}:${partition}${key}`;
}

/** @internal Makes record keys. Undefined for tables without them. `columns` need only be those of the key. */
export function recordKeys(config: TableConfig, columns: readonly HudiField[], setting: Setting = (key) => config.get(key), source: 'stored' | 'input' = 'stored'): KeyGenerator['key'] {
  const { recordKeyFields, partitionSpec } = config;
  const kind = config.keyGenerator ?? inferKeyGenerator(recordKeyFields.length, partitionSpec);
  if (kind === 'user-provided') {
    throw new UnsupportedHudiFeatureError(`The table uses the key generator ${config.get('hoodie.table.keygenerator.class') ?? 'of another application'}`);
  }
  const flag = (key: string): boolean => setting(key)?.toLowerCase() === 'true';
  const named = recordKeyFields.length > 1 || kind === 'complex' && !flag('hoodie.write.complex.keygen.new.encoding');
  return compileKey(columns, recordKeyFields, named, flag(LOGICAL_TIMES), source === 'input');
}

/** @internal Compiles the key generator of a table for rows with these columns. */
export function keyGenerator(config: TableConfig, columns: readonly HudiField[], setting: Setting = (key) => config.get(key)): KeyGenerator {
  const { recordKeyFields, partitionSpec } = config;
  const key = recordKeys(config, columns, setting, 'input');
  const kind = config.keyGenerator ?? inferKeyGenerator(recordKeyFields.length, partitionSpec);
  const flag = (name: string): boolean => setting(name)?.toLowerCase() === 'true';
  const readable = flag(LOGICAL_TIMES);
  const slashes = partitionSpec.length === 1 && flag('hoodie.datasource.write.slash.separated.date.partitioning');
  const { hiveStyle, urlEncoded } = config;
  const given = parsePartitionColumns(setting(PARTITION_COLUMNS));
  const parts = partitionSpec.map(({ name, type = given.find((column) => column.name === name)?.type }) => {
    const path = pathOf(columns, name, 'Partition');
    const isUnknown = kind === 'custom' && type === undefined;
    const isTime = type === 'TIMESTAMP' || type === undefined && kind === 'timestamp';
    const print = isTime ? timePartition(setting, path.type, name) : keyText(path.type, name, readable);
    return {
      read: reader(path),
      text(value: unknown): string {
        if (isUnknown) {throw invalid(`The table does not say how it names the folders of ${name}. Set ${PARTITION_COLUMNS}, for example to ${partitionSpec.map((column) => `${column.name}:SIMPLE`).join()}, with TIMESTAMP for times`);}
        let text = isTime ? print(value) : value === null || value === undefined ? '' : print(value);
        if (text === '') {text = NULL_PARTITION;}
        else if (urlEncoded) {text = escapePartition(text);}
        if (slashes && !isTime && !breakingDash.test(text)) {text = text.replaceAll('-', '/');}
        return hiveStyle ? `${name}=${text}` : text;
      },
      cache: new Map<unknown, string>(),
    };
  });
  const [only] = parts;
  if (!only) {return { key, partition: () => '' };}
  // Batches repeat few partition values many times.
  const textOf = ({ cache, text }: (typeof parts)[number], value: unknown): string => {
    // Map treats both zeros as the same key, but their floating-point folders are 0.0 and -0.0.
    const cacheKey = Object.is(value, -0) ? negativeZero : value;
    let found = cache.get(cacheKey);
    if (found === undefined) {
      found = text(value);
      if (parts.length === 1) {checkPartitionPath(found);}
      if (cache.size >= 10_000 || value instanceof Uint8Array) {cache.clear();}
      cache.set(cacheKey, found);
    }
    return found;
  };
  if (parts.length === 1) {return { key, partition: (batch, row) => textOf(only, only.read(batch, row)) };}
  const paths = new Set<string>();
  return {
    key,
    partition(batch, row) {
      let path = '';
      for (const part of parts) {path += `${path && '/'}${textOf(part, part.read(batch, row))}`;}
      if (!paths.has(path)) {
        checkPartitionPath(path);
        paths.add(path);
      }
      return path;
    },
  };
}

/** @internal Splits a record key into the values of its columns. Null stands for a missing one. */
export function splitRecordKey(key: string, names: readonly string[]): (string | null)[] {
  if (names.length === 1 && !key.startsWith(`${names[0] as string}:`)) {return [key];}
  const values: (string | null)[] = [];
  let position = 0;
  for (const [index, name] of names.entries()) {
    if (!key.startsWith(`${name}:`, position)) {throw corrupt(`Record key ${JSON.stringify(key)} does not have the columns ${names.join(', ')}`);}
    const start = position + name.length + 1;
    const next = names[index + 1];
    const end = next === undefined ? key.length : key.indexOf(`,${next}:`, start);
    if (end < 0) {throw corrupt(`Record key ${JSON.stringify(key)} does not have the columns ${names.join(', ')}`);}
    const text = key.slice(start, end);
    values.push(text === '__null__' ? null : text === '__empty__' ? '' : text);
    position = end + 1;
  }
  return values;
}
