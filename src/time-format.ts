import { invalid } from './errors.js';

/** @internal The time zone to print or read a date in. Undefined stands for the zone of this machine. */
export type Zone = string | undefined;

const formatters = new Map<string, Intl.DateTimeFormat>();

function zoneParts(zone: string, ms: number): Record<string, number> {
  let formatter = formatters.get(zone);
  if (!formatter) {
    try {
      formatter = new Intl.DateTimeFormat('en-US', {
        timeZone: zone, hourCycle: 'h23', year: 'numeric', month: 'numeric', day: 'numeric', hour: 'numeric', minute: 'numeric', second: 'numeric',
        era: 'short',
      });
    } catch (error) {
      throw invalid(`Unknown time zone ${JSON.stringify(zone)}`, error);
    }
    formatters.set(zone, formatter);
  }
  const parts: Record<string, number> = {};
  for (const { type, value } of formatter.formatToParts(ms)) {parts[type] = type === 'era' ? Number(value.startsWith('B')) : Number(value);}
  return parts;
}

const fixedZone = /^(?:GMT|UTC)?([+-])(\d{1,2})(?::?(\d{2}))?$/u;

/** @internal Seconds that a zone is ahead of UTC at some time. */
export function zoneOffset(zone: Zone, ms: number): number {
  if (zone === undefined) {return Math.round(new Date(ms).getTimezoneOffset() * -60);}
  if (/^(?:UTC|GMT|Z|Etc\/UTC)$/u.test(zone)) {return 0;}
  const fixed = fixedZone.exec(zone);
  if (fixed) {return (Number(fixed[2]) * 60 + Number(fixed[3] ?? 0)) * 60 * (fixed[1] === '-' ? -1 : 1);}
  const { year = 0, month = 1, day = 1, hour = 0, minute = 0, second = 0, era = 0 } = zoneParts(zone, ms);
  const local = new Date(0);
  local.setUTCFullYear(era ? 1 - year : year, month - 1, day);
  local.setUTCHours(hour, minute, second);
  return Math.round((local.getTime() - Math.floor(ms / 1000) * 1000) / 1000);
}

const months = ['January', 'February', 'March', 'April', 'May', 'June', 'July', 'August', 'September', 'October', 'November', 'December'];
const days = ['Sunday', 'Monday', 'Tuesday', 'Wednesday', 'Thursday', 'Friday', 'Saturday'];

type Token = { readonly letter: string; readonly count: number } | { readonly text: string };

function tokens(pattern: string): Token[] {
  const result: Token[] = [];
  let index = 0;
  while (index < pattern.length) {
    const char = pattern[index] as string;
    if (char === "'") {
      let text = '';
      index++;
      if (pattern[index] === "'") {result.push({ text: "'" }); index++; continue;}
      while (index < pattern.length) {
        if (pattern[index] !== "'") {text += pattern[index++];}
        else if (pattern[index + 1] === "'") {text += "'"; index += 2;}
        else {break;}
      }
      index++;
      result.push({ text });
    } else if (/[A-Za-z]/u.test(char)) {
      let end = index;
      while (pattern[end] === char) {end++;}
      if (!'GCYxweEyDMdaKhHkmsSZz'.includes(char)) {throw invalid(`Date pattern ${JSON.stringify(pattern)} has the unknown letter ${char}`);}
      result.push({ letter: char, count: end - index });
      index = end;
    } else {result.push({ text: char }); index++;}
  }
  return result;
}

const dayMs = 86_400_000;

/** `Date.UTC` takes the years up to 99 for those of the last century. */
function startOfYear(year: number): number {
  const date = new Date(0);
  return date.setUTCFullYear(year, 0, 1);
}

/** Year and week of ISO 8601. */
function isoWeek(date: Date): [year: number, week: number] {
  const thursday = new Date(date.getTime() + (4 - (date.getUTCDay() || 7)) * dayMs);
  const year = thursday.getUTCFullYear();
  return [year, Math.floor((thursday.getTime() - startOfYear(year)) / dayMs / 7) + 1];
}

function offsetText(offset: number, colon: boolean): string {
  const size = Math.floor(Math.abs(offset) / 60);
  return `${offset < 0 ? '-' : '+'}${String(Math.floor(size / 60)).padStart(2, '0')}${colon ? ':' : ''}${String(size % 60).padStart(2, '0')}`;
}

function year(value: number, count: number): string {
  return count === 2 ? String(Math.abs(value) % 100).padStart(2, '0') : `${value < 0 ? '-' : ''}${String(Math.abs(value)).padStart(count, '0')}`;
}

function print(letter: string, count: number, date: Date, offset: number, zone: Zone, micros: number): string {
  const pad = (value: number): string => String(value).padStart(count, '0');
  const name = (names: readonly string[], index: number): string => count >= 4 ? names[index] as string : (names[index] as string).slice(0, 3);
  switch (letter) {
    case 'G': return date.getUTCFullYear() > 0 ? 'AD' : 'BC';
    case 'C': return pad(Math.floor(date.getUTCFullYear() / 100));
    case 'y': return year(date.getUTCFullYear(), count);
    case 'Y': return year(date.getUTCFullYear() > 0 ? date.getUTCFullYear() : 1 - date.getUTCFullYear(), count);
    case 'x': return year(isoWeek(date)[0], count);
    case 'w': return pad(isoWeek(date)[1]);
    case 'e': return pad(date.getUTCDay() || 7);
    case 'E': return name(days, date.getUTCDay());
    case 'D': return pad(Math.floor((date.getTime() - startOfYear(date.getUTCFullYear())) / dayMs) + 1);
    case 'M': return count >= 3 ? name(months, date.getUTCMonth()) : pad(date.getUTCMonth() + 1);
    case 'd': return pad(date.getUTCDate());
    case 'a': return date.getUTCHours() < 12 ? 'AM' : 'PM';
    case 'K': return pad(date.getUTCHours() % 12);
    case 'h': return pad(date.getUTCHours() % 12 || 12);
    case 'H': return pad(date.getUTCHours());
    case 'k': return pad(date.getUTCHours() || 24);
    case 'm': return pad(date.getUTCMinutes());
    case 's': return pad(date.getUTCSeconds());
    case 'S': return `${String(date.getUTCMilliseconds()).padStart(3, '0')}${String(micros).padStart(3, '0')}`.padEnd(count, '0').slice(0, count);
    case 'Z': return count >= 3 ? zone ?? Intl.DateTimeFormat().resolvedOptions().timeZone : offsetText(offset, count === 2);
    default: {
      const style = count >= 4 ? 'long' : 'short';
      const parts = new Intl.DateTimeFormat('en-US', { ...(zone !== undefined && { timeZone: zone }), timeZoneName: style })
        .formatToParts(date.getTime() - offset * 1000);
      return parts.find(({ type }) => type === 'timeZoneName')?.value ?? '';
    }
  }
}

/**
 * @internal Compiles a date pattern as the Joda-Time library reads it, such as `yyyy/MM/dd`. `micros` come on top of the milliseconds.
 * Java's own formatter, which Spark uses, puts a plus in front of years with more than four digits.
 */
export function dateFormatter(pattern: string, hasPlus = false): (ms: number, zone: Zone, micros?: number) => string {
  const steps = tokens(pattern);
  return (ms, zone, micros = 0) => {
    const offset = zoneOffset(zone, ms);
    const local = new Date(ms + offset * 1000);
    let text = '';
    for (const step of steps) {
      if (hasPlus && 'letter' in step && step.letter === 'y' && step.count >= 4 && local.getUTCFullYear() > 9999) {text += '+';}
      text += 'text' in step ? step.text : print(step.letter, step.count, local, offset, zone, micros);
    }
    return text;
  };
}

export interface ParsedDate {
  readonly ms: number;
  /** What the text says beyond milliseconds. */
  readonly micros?: number;
  /** The zone the text names. */
  readonly offset?: number;
}

const numberWidths: Readonly<Record<string, number>> = {
  C: 9, y: 9, Y: 9, x: 9, w: 2, e: 1, D: 3, M: 2, d: 2, K: 2, h: 2, H: 2, k: 2, m: 2, s: 2,
};

/** @internal Compiles a date pattern for reading. The parser returns undefined for texts of another form. */
export function dateParser(pattern: string): (text: string, zone: Zone) => ParsedDate | undefined {
  const steps = tokens(pattern);
  const isNumber = (step: Token | undefined): boolean => step !== undefined && 'letter' in step
    && (step.letter === 'S' || step.letter in numberWidths && !(step.letter === 'M' && step.count >= 3));
  return (text, zone) => {
    const found: Record<string, number> = {};
    let offset: number | undefined;
    let micros = 0;
    let position = 0;
    for (const [index, step] of steps.entries()) {
      if ('text' in step) {
        if (!text.startsWith(step.text, position)) {return undefined;}
        position += step.text.length;
        continue;
      }
      const { letter, count } = step;
      const rest = text.slice(position);
      let match: RegExpExecArray | null;
      if (isNumber(step)) {
        const width = letter === 'S' || isNumber(steps[index + 1]) ? count : Math.max(numberWidths[letter] as number, count);
        match = new RegExp(`^${'yYx'.includes(letter) ? '[+-]?' : ''}\\d{1,${width}}`, 'u').exec(rest);
        if (!match) {return undefined;}
        found[letter] = letter === 'S' ? Number(match[0].padEnd(3, '0').slice(0, 3)) : Number(match[0]);
        if (letter === 'S') {micros = Number(match[0].slice(3, 6).padEnd(3, '0'));}
        if ('yY'.includes(letter) && count === 2 && match[0].length === 2) {
          const pivot = new Date().getUTCFullYear() - 50;
          found[letter] = pivot + ((Number(match[0]) - pivot % 100) + 100) % 100;
        }
      } else if (letter === 'Z') {
        match = /^(?:Z|[+-]\d{2}(?::?\d{2})?|[A-Za-z]+(?:\/[A-Za-z_]+)*)/u.exec(rest);
        if (!match) {return undefined;}
        const [name] = match;
        if (/^[+-]/u.test(name)) {offset = zoneOffset(name, 0);}
        else {
          const wall = localTime(found);
          offset = zoneOffset(name, wall - zoneOffset(name, wall) * 1000);
        }
      } else {
        const names = letter === 'M' ? months : letter === 'E' ? days : letter === 'a' ? ['AM', 'PM'] : undefined;
        if (!names) {throw invalid(`Reading dates with the pattern letter ${letter} is not possible`);}
        const at = names.findIndex((name) => rest.toLowerCase().startsWith((letter === 'a' ? name : name.slice(0, 3)).toLowerCase()));
        if (at < 0) {return undefined;}
        const name = names[at] as string;
        match = [rest.toLowerCase().startsWith(name.toLowerCase()) ? name : name.slice(0, 3)] as unknown as RegExpExecArray;
        found[letter] = letter === 'M' ? at + 1 : at;
      }
      position += match[0].length;
    }
    if (position !== text.length) {return undefined;}
    const wall = localTime(found);
    if (Number.isNaN(wall)) {return undefined;}
    if (offset !== undefined) {return { ms: wall - offset * 1000, micros, offset };}
    const guess = wall - zoneOffset(zone, wall) * 1000;
    return { ms: wall - zoneOffset(zone, guess) * 1000, micros };
  };
}

function localTime(found: Record<string, number>): number {
  const { y, Y, M = 1, d = 1, D, K, h, H, k, a = 0, m = 0, s = 0, S = 0 } = found;
  const hour = H ?? (k === undefined ? K === undefined ? h === undefined ? 0 : h % 12 + a * 12 : K + a * 12 : k % 24);
  const date = new Date(0);
  date.setUTCFullYear(y ?? Y ?? 2000, D === undefined ? M - 1 : 0, D ?? d);
  if (D === undefined && (date.getUTCMonth() !== M - 1 || date.getUTCDate() !== d) || hour > 23 || m > 59 || s > 59) {return Number.NaN;}
  return date.getTime() + ((hour * 60 + m) * 60 + s) * 1000 + S;
}
