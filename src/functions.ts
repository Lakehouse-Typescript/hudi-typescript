import { invalid, UnsupportedHudiFeatureError } from './errors.js';
import { javaRegex, javaReplacement } from './java-regex.js';
import { keyText } from './key-generator.js';
import { describeType, kindOf } from './schema.js';
import type { HudiType } from './schema.js';
import { dateFormatter, dateParser, zoneOffset } from './time-format.js';
import type { Zone } from './time-format.js';
import { floorDiv, javaNumber, same } from './values.js';
import type { Convert } from './values.js';

/** @internal What a function makes of a column. Null stays null, and any other value can become null too. */
export interface ColumnFunction {
  readonly type: HudiType;
  readonly apply: Convert;
  /** A bigger value never gives a smaller result, and no value gives null. */
  readonly isMonotonic: boolean;
  /** The result depends on the time zone. */
  readonly usesZone: boolean;
}

const functions = {
  lower: [], upper: [], length: [], trim: ['trimString'], ltrim: ['trimString'], rtrim: ['trimString'], substring: ['pos', 'len'],
  regexp_extract: ['pattern', 'idx'], regexp_replace: ['pattern', 'replacement'],
  year: [], month: [], day: [], hour: [], date_add: ['days'], date_sub: ['days'], to_date: ['format'], to_timestamp: ['format'],
  unix_timestamp: ['format'], from_unixtime: ['format'], date_format: ['format'], identity: [],
} as const;

/** A function that expression indexes and filters know. It works as in Spark. */
export type FunctionName = keyof typeof functions;

/** @internal The options that a function takes, in the order of its arguments in SQL. */
export const functionOptions: Readonly<Record<string, readonly string[]>> = functions;
const optional = new Set(['trimString', 'format']);

/** @internal The options of a function in one form, whoever wrote them down. */
export function functionKey(name: string, options: Readonly<Record<string, string>>): string {
  return JSON.stringify([name, ...(functionOptions[name] ?? []).map((option) => options[option] ?? null)]);
}

/** @internal Names what a function makes of a column. */
export const resultKey = (column: string, name: string, options: Readonly<Record<string, string>>): string => `${functionKey(name, options)} ${column}`;

type Options = Readonly<Record<string, string>>;

const dayMicros = 86_400_000_000n;
const secondsPattern = 'yyyy-MM-dd HH:mm:ss';
const texts = new Set(['string', 'uuid', 'enum']);
const instants = new Set(['timestamp', 'timestamp_millis']);
const localTimes = new Set(['timestamp_ntz', 'timestamp_ntz_millis']);

function wholeNumber(options: Options, name: string, label: string): number {
  const text = options[name] ?? '';
  if (!/^[+-]?\d{1,9}$/u.test(text)) {throw invalid(`${label} needs the whole number ${name}, not ${JSON.stringify(text)}`);}
  return Number(text);
}

/** The time that a clock in a zone shows, as if it were UTC. */
const toLocal = (micros: bigint, zone: Zone): bigint => micros + BigInt(zoneOffset(zone, Number(floorDiv(micros, 1000n)))) * 1_000_000n;

/** The point in time at which a clock in a zone shows this. Times that a clock skips are later by what it skips, and of two the first counts. */
function fromLocal(micros: bigint, zone: Zone): bigint {
  const wall = Number(floorDiv(micros, 1000n));
  const [before, after] = [zoneOffset(zone, wall - 86_400_000), zoneOffset(zone, wall + 86_400_000)];
  const isLater = before !== after && zoneOffset(zone, wall - before * 1000) !== before && zoneOffset(zone, wall - after * 1000) === after;
  return micros - BigInt(isLater ? after : before) * 1_000_000n;
}

function dayOf(year: number, month: number, day: number): number | null {
  const date = new Date(0);
  date.setUTCFullYear(year, month - 1, day);
  return date.getUTCMonth() === month - 1 && date.getUTCDate() === day ? date.getTime() / 86_400_000 : null;
}

const datePart = String.raw`([+-]?\d{4,7})(?:-(\d{1,2})(?:-(\d{1,2})`;
const dateText = new RegExp(`^${datePart}(?:[ T][^]*)?)?)?$`, 'u');
const timeText = new RegExp(String.raw`^${datePart.replace('7', '6')}(?:[ T](\d{1,2})(?::(\d{1,2})(?::(\d{1,2})(?:\.(\d*))?([^\d:.][^]*)?)?)?)?)?)?$`, 'u');

/** Spaces that Spark takes off around a date or time. */
const strip = (text: string): string => text.replace(/^[\0- \x7F]+|[\0- \x7F]+$/gu, '');

/** Reads a date as Spark's cast does. */
function castDate(text: string): number | null {
  const match = dateText.exec(strip(text));
  return match && dayOf(Number(match[1]), Number(match[2] ?? 1), Number(match[3] ?? 1));
}

const zoneText = /^(?:Z|(?:UTC|GMT|UT)?[+-]\d{1,2}(?::?\d{2})?|UTC|GMT|UT|[A-Z][A-Za-z_]+(?:\/[A-Za-z_+\-0-9]+)+)$/u;

/** Reads a time as Spark's cast does. */
function castTime(text: string, zone: Zone): bigint | null {
  const match = timeText.exec(strip(text));
  if (!match) {return null;}
  const [, year, month = 1, day = 1, hour = 0, minute = 0, second = 0, fraction = '', named] = match;
  const days = dayOf(Number(year), Number(month), Number(day));
  if (days === null || Number(hour) > 23 || Number(minute) > 59 || Number(second) > 59) {return null;}
  const local = BigInt(days) * dayMicros + BigInt((Number(hour) * 60 + Number(minute)) * 60 + Number(second)) * 1_000_000n + BigInt(fraction.slice(0, 6).padEnd(6, '0'));
  if (named === undefined) {return fromLocal(local, zone);}
  const name = named.trim();
  if (!zoneText.test(name)) {return null;}
  try {return fromLocal(local, name.replace(/^UT(?!C)/u, 'UTC'));} catch {return null;}
}

/** Letters that mean the same to Java's formatter as to {@link dateFormatter}. */
function checkPattern(pattern: string, label: string, letters: RegExp): string {
  const plain = pattern.replaceAll("''", '').replace(/'[^']*'/gu, ' ');
  const wrong = /[A-Za-z]+/gu;
  for (let match = wrong.exec(plain); match; match = wrong.exec(plain)) {
    const rest = match[0].replace(letters, '');
    if (rest !== '') {throw new UnsupportedHudiFeatureError(`${label} has the pattern ${JSON.stringify(pattern)}, whose letters ${rest} this package leaves to Java`);}
  }
  if (/[[\]{}#]/u.test(plain)) {throw new UnsupportedHudiFeatureError(`${label} has the pattern ${JSON.stringify(pattern)}, which this package leaves to Java`);}
  return pattern;
}

const printable = /(?<!y)y{4}(?!y)|(?<!y)y{2}(?!y)|(?<!M)M{1,4}(?!M)|(?<!d)d{1,2}(?!d)|(?<!H)H{1,2}(?!H)|(?<!h)h{1,2}(?!h)|(?<!m)m{1,2}(?!m)|(?<!s)s{1,2}(?!s)|(?<!S)S{1,6}(?!S)|(?<!E)E{1,4}(?!E)|(?<!a)a(?!a)|(?<!D)D{3}(?!D)/gu;
const readable = /(?<!y)y{4}(?!y)|(?<!M)M{2}(?!M)|(?<!d)d{2}(?!d)|(?<!H)H{2}(?!H)|(?<!m)m{2}(?!m)|(?<!s)s{2}(?!s)|(?<!S)S{1,6}(?!S)/gu;

/** Prints times by a pattern of Java. */
function timePrinter(pattern: string, label: string): (micros: bigint, zone: Zone) => string {
  const print = dateFormatter(checkPattern(pattern, label, printable), true);
  return (micros, zone) => {
    const ms = floorDiv(micros, 1000n);
    return print(Number(ms), zone, Number(micros - ms * 1000n));
  };
}

/** Reads texts by a pattern of Java. Every number has to have all of its digits. */
function timeReader(pattern: string, label: string): (text: string, zone: Zone) => bigint | null {
  checkPattern(pattern, label, readable);
  if (!pattern.includes('yyyy')) {throw new UnsupportedHudiFeatureError(`${label} has the pattern ${JSON.stringify(pattern)}, which needs a year`);}
  const parse = dateParser(pattern);
  const print = dateFormatter(pattern, true);
  const fraction = /S*$/u.exec(pattern)?.[0].length ?? 0;
  if (pattern.slice(0, pattern.length - fraction).includes('S')) {throw new UnsupportedHudiFeatureError(`${label} has the pattern ${JSON.stringify(pattern)}, whose fraction has to be at the end`);}
  return (text, zone) => {
    const found = parse(text, 'UTC');
    const printed = found && print(found.ms, 'UTC', found.micros);
    // The end of a fraction can be left out.
    if (!found || !printed?.startsWith(text) || !/^0*$/u.test(printed.slice(text.length)) || printed.length > text.length && printed.length - text.length >= fraction) {return null;}
    return fromLocal(BigInt(found.ms) * 1000n + BigInt(found.micros ?? 0), zone);
  };
}

function isDigitString(type: HudiType): boolean {
  return ['int', 'long'].includes(kindOf(type));
}

/** @internal Compiles one of the functions that expression indexes know, for columns of a type. They work as in Spark. */
export function columnFunction(name: string, options: Options, type: HudiType, zone: Zone, column: string): ColumnFunction {
  const kind = kindOf(type);
  const label = `${name}(${column})`;
  const known = functionOptions[name];
  if (!known) {throw new UnsupportedHudiFeatureError(`There is no function ${name}. The functions are ${Object.keys(functionOptions).join(', ')}`);}
  for (const option of known) {
    if (options[option] === undefined && !optional.has(option)) {throw invalid(`${label} needs the option ${option}`);}
  }
  if (name === 'date_format' && options.format === undefined) {throw invalid(`${label} needs the option format`);}
  const refuse = (): Error => new UnsupportedHudiFeatureError(`${label} does not work with a column of type ${describeType(type)}`);
  const made = (result: HudiType, apply: Convert, { isMonotonic = false, usesZone = false } = {}): ColumnFunction => ({ type: result, apply, isMonotonic, usesZone });
  const text = (result: HudiType, apply: (value: string) => unknown): ColumnFunction => {
    if (!texts.has(kind)) {throw refuse();}
    return made(result, apply as Convert);
  };
  const micros: Convert = kind.endsWith('_millis') ? (value) => (value as bigint) * 1000n : same;

  /** The column as a date. */
  const date = (result: HudiType, apply: (days: number) => unknown, isMonotonic: boolean): ColumnFunction => {
    if (kind === 'date') {return made(result, apply as Convert, { isMonotonic });}
    if (localTimes.has(kind)) {return made(result, (value) => apply(Number(floorDiv(micros(value) as bigint, dayMicros))), { isMonotonic });}
    if (instants.has(kind)) {
      // Clocks that go back over midnight show an earlier date later on.
      return made(result, (value) => apply(Number(floorDiv(toLocal(micros(value) as bigint, zone), dayMicros))), { isMonotonic: isMonotonic && zone === 'UTC', usesZone: true });
    }
    if (!texts.has(kind)) {throw refuse();}
    return made(result, (value) => {
      const days = castDate(value as string);
      return days === null ? null : apply(days);
    });
  };
  /** The column as a point in time. */
  const time = (
    result: HudiType, apply: (micros: bigint) => unknown, isMonotonic: boolean, read?: (text: string, zone: Zone) => bigint | null, usesZone = true,
  ): ColumnFunction => {
    if (kind === 'date') {return made(result, (value) => apply(fromLocal(BigInt(value as number) * dayMicros, zone)), { isMonotonic, usesZone: true });}
    if (localTimes.has(kind)) {return made(result, (value) => apply(fromLocal(micros(value) as bigint, zone)), { isMonotonic, usesZone: true });}
    if (instants.has(kind)) {return made(result, (value) => apply(micros(value) as bigint), { isMonotonic, usesZone });}
    if (!texts.has(kind)) {throw refuse();}
    const parse = read ?? castTime;
    return made(result, (value) => {
      const found = parse(value as string, zone);
      return found === null ? null : apply(found);
    }, { usesZone: true });
  };
  const trim = (start: boolean, end: boolean): ColumnFunction => {
    const chars = new Set(options.trimString ?? ' ');
    return text('string', (value) => {
      const all = Array.from(value);
      let from = 0;
      let to = all.length;
      while (start && from < to && chars.has(all[from] as string)) {from++;}
      while (end && to > from && chars.has(all[to - 1] as string)) {to--;}
      return from === 0 && to === all.length ? value : all.slice(from, to).join('');
    });
  };

  switch (name) {
    case 'lower': return text('string', (value) => value.toLowerCase());
    case 'upper': return text('string', (value) => value.toUpperCase());
    case 'trim': return trim(true, true);
    case 'ltrim': return trim(true, false);
    case 'rtrim': return trim(false, true);
    case 'length': return text('int', (value) => {
      let count = 0;
      for (const _ of value) {count++;}
      return count;
    });
    case 'substring': {
      const [pos, length] = [wholeNumber(options, 'pos', label), wholeNumber(options, 'len', label)];
      return text('string', (value) => {
        const all = Array.from(value);
        const from = pos > 0 ? pos - 1 : pos < 0 ? all.length + pos : 0;
        return all.slice(Math.max(0, from), Math.max(0, from + length)).join('');
      });
    }
    case 'regexp_extract': {
      const [regex, group] = [javaRegex(options.pattern as string), wholeNumber(options, 'idx', label)];
      return text('string', (value) => {
        regex.lastIndex = 0;
        const match = regex.exec(value);
        if (match && (group < 0 || group >= match.length)) {throw invalid(`${label} asks for the group ${group}, which its pattern does not have`);}
        return match?.[group] ?? '';
      });
    }
    case 'regexp_replace': {
      const [regex, replace] = [javaRegex(options.pattern as string), javaReplacement(options.replacement as string)];
      return text('string', (value) => value.replace(regex, (...found) => replace(found.slice(0, found.findIndex((item) => typeof item === 'number')) as unknown as RegExpExecArray)));
    }
    case 'year': return date('int', (days) => new Date(days * 86_400_000).getUTCFullYear(), true);
    case 'month': return date('int', (days) => new Date(days * 86_400_000).getUTCMonth() + 1, false);
    case 'day': return date('int', (days) => new Date(days * 86_400_000).getUTCDate(), false);
    case 'hour': {
      const hour = (local: bigint): number => Number(floorDiv(local, 3_600_000_000n) - floorDiv(local, dayMicros) * 24n);
      return localTimes.has(kind) ? made('int', (value) => hour(micros(value) as bigint)) : time('int', (value) => hour(toLocal(value, zone)), false);
    }
    case 'date_add': case 'date_sub': {
      const days = wholeNumber(options, 'days', label) * (name === 'date_add' ? 1 : -1);
      return date('date', (value) => value + days, true);
    }
    case 'to_date': {
      const { format } = options;
      if (format === undefined || !texts.has(kind)) {return date('date', (days) => days, true);}
      const read = timeReader(format, label);
      return text('date', (value) => {
        const found = read(value, 'UTC');
        return found === null ? null : Number(floorDiv(found, dayMicros));
      });
    }
    case 'to_timestamp': return time('timestamp', (value) => value, true, options.format === undefined || !texts.has(kind) ? undefined : timeReader(options.format, label), false);
    case 'unix_timestamp':
      if (localTimes.has(kind)) {return made('long', (value) => (micros(value) as bigint) / 1_000_000n, { isMonotonic: true });}
      return time('long', (value) => value / 1_000_000n, true, texts.has(kind) ? timeReader(options.format ?? secondsPattern, label) : undefined, false);
    case 'from_unixtime': {
      if (!isDigitString(type)) {throw refuse();}
      const print = timePrinter(options.format ?? secondsPattern, label);
      return made('string', (value) => print(BigInt(value as number | bigint) * 1_000_000n, zone), { usesZone: true });
    }
    case 'date_format': {
      const print = timePrinter(options.format as string, label);
      if (localTimes.has(kind)) {return made('string', (value) => print(micros(value) as bigint, 'UTC'));}
      return time('string', (value) => print(value, zone), false);
    }
    default: return made(type, same, { isMonotonic: true });
  }
}

/** @internal A value as Java's `toString` prints what Spark hands out for it. */
export function printedText(type: HudiType, column: string): (value: unknown) => string {
  const kind = kindOf(type);
  if (localTimes.has(kind)) {return localText(type);}
  if (!instants.has(kind)) {return keyText(type, column);}
  const print = dateFormatter('yyyy-MM-dd HH:mm:ss.SSSSSS');
  return (value) => {
    const micros = kind === 'timestamp' ? value as bigint : (value as bigint) * 1000n;
    const ms = floorDiv(micros, 1000n);
    return print(Number(ms), undefined, Number(micros - ms * 1000n)).replace(/0{1,5}$/u, '');
  };
}

/** `java.time.LocalDateTime` leaves out seconds that are zero, and prints fractions in groups of three digits. */
function localText(type: HudiType): (value: unknown) => string {
  const factor = kindOf(type) === 'timestamp_ntz' ? 1n : 1000n;
  const print = dateFormatter("yyyy-MM-dd'T'HH:mm");
  return (value) => {
    const micros = (value as bigint) * factor;
    const seconds = Number(floorDiv(micros, 1_000_000n));
    const fraction = Number(micros - BigInt(seconds) * 1_000_000n);
    const second = ((seconds % 60) + 60) % 60;
    const digits = fraction === 0 ? '' : `.${String(fraction).padStart(6, '0').replace(/000$/u, '')}`;
    return `${print(seconds * 1000, 'UTC')}${second === 0 && fraction === 0 ? '' : `:${String(second).padStart(2, '0')}${digits}`}`;
  };
}

/** @internal The text of a value in a secondary index: what Java prints of the form that Spark works with inside. */
export function indexText(type: HudiType): ((value: unknown) => string) | undefined {
  switch (kindOf(type)) {
    case 'string': case 'uuid': case 'enum': return (value) => value as string;
    case 'int': case 'long': case 'date': case 'time_millis': case 'time_micros': case 'timestamp': return String;
    case 'timestamp_millis': return (value) => String((value as bigint) * 1000n);
    case 'float': return (value) => javaNumber(value as number, true);
    case 'double': return (value) => javaNumber(value as number);
    default: return undefined;
  }
}
