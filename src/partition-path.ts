import type { HudiField, HudiType } from './schema.js';
import { kindOf } from './schema.js';
import { encodeUtf8 } from './text.js';
import { parseDate, parseDecimal } from './values.js';

/** The folder of rows whose partition column is null or empty. */
export const NULL_PARTITION = '__HIVE_DEFAULT_PARTITION__';

// eslint-disable-next-line no-control-regex
const escaped = /[\u0001-\u001f"#%'*/:=?\\\u007f{[\]^]/gu;

/** @internal Encodes the characters that Hudi keeps out of folder names. */
export function escapePartition(value: string): string {
  return value.replace(escaped, (char) => `%${char.charCodeAt(0).toString(16).toUpperCase().padStart(2, '0')}`);
}

/** @internal A partition's folder as a part of the names of file groups, where dots, dashes and underscores separate things. */
export function escapeGroupName(partition: string): string {
  return escapePartition(partition).replace(/[._-]/gu, (sign) => `%${sign.charCodeAt(0).toString(16).toUpperCase()}`);
}

/** @internal */
export function unescapePartition(value: string): string {
  return value.replace(/%([0-9a-f]{2})/giu, (_, code: string) => String.fromCharCode(Number.parseInt(code, 16)));
}

const looseDate = /^(\d{4})[-/]?(?:(\d{2})[-/]?(?:(\d{2})(?:[-/T ]?(\d{2})(?::(\d{2})(?::(\d{2})(?:\.(\d{1,6}))?)?)?)?)?)?/u;

/** Reads dates in the forms that folders use: `2025-01-31`, `20250131`, `2025/01/31` and with an hour behind them. */
function parsePathTime(text: string): bigint | undefined {
  const match = looseDate.exec(text);
  if (!match) {return undefined;}
  const [, year = '', month = '01', day = '01', hour = '00', minute = '00', second = '00', fraction = ''] = match;
  const days = parseDate(`${year}-${month}-${day}`);
  return (BigInt(days) * 86_400n + BigInt(Number(hour) * 3600 + Number(minute) * 60 + Number(second))) * 1_000_000n
    + BigInt(fraction.padEnd(6, '0'));
}

function parsePartitionText(text: string, type: HudiType): unknown {
  if (typeof type !== 'string' && type.type === 'decimal') {return parseDecimal(text, type.scale, true);}
  switch (kindOf(type)) {
    case 'string': case 'enum': case 'uuid': return text;
    case 'int': return Number.parseInt(text, 10);
    case 'long': case 'time_micros': return BigInt(text);
    case 'float': case 'double': return Number(text);
    case 'boolean': return text.toLowerCase() === 'true';
    case 'date': {
      const micros = parsePathTime(text);
      return micros === undefined ? null : Number(micros / 86_400_000_000n);
    }
    case 'timestamp': case 'timestamp_ntz': return parsePathTime(text) ?? null;
    case 'timestamp_millis': case 'timestamp_ntz_millis': {
      const micros = parsePathTime(text);
      return micros === undefined ? null : micros / 1000n;
    }
    default: return encodeUtf8(text);
  }
}

/** @internal Splits a partition path into one text per partition column. Undefined where the two do not line up. */
export function partitionTexts(path: string, names: readonly string[]): (string | null)[] | undefined {
  if (names.length === 0) {return [];}
  const strip = (text: string, name: string): string => text.startsWith(`${name}=`) ? text.slice(name.length + 1) : text;
  const [only = ''] = names;
  const parts = path.split('/');
  const texts = names.length === 1 ? [strip(path, only)] : parts.length === names.length
    ? parts.map((part, index) => strip(part, names[index] as string)) : undefined;
  return texts?.map((text) => text === NULL_PARTITION ? null : unescapePartition(text));
}

/** @internal Values of the partition columns, taken from the folder. For files that do not hold these columns. */
export function partitionValues(path: string, names: readonly string[], fields: readonly HudiField[]): ReadonlyMap<string, unknown> {
  const texts = partitionTexts(path, names);
  const values = new Map<string, unknown>();
  for (const [index, name] of names.entries()) {
    const type = fields.find((field) => field.name === name)?.type;
    const text = texts?.[index];
    if (type !== undefined && text !== undefined) {values.set(name, text === null ? null : parsePartitionText(text, type));}
  }
  return values;
}
