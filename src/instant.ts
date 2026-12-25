import { invalid } from './errors.js';

export type InstantState = 'requested' | 'inflight' | 'completed';
export type InstantAction =
  | 'commit' | 'deltacommit' | 'replacecommit' | 'clustering' | 'clean' | 'compaction' | 'logcompaction' | 'indexing'
  | 'rollback' | 'savepoint' | 'restore' | 'schemacommit';

/** One action on the table's timeline. */
export interface HudiInstant {
  /** When the action was requested. It names the action: file names and `_hoodie_commit_time` carry it. */
  readonly time: string;
  readonly action: InstantAction;
  readonly state: InstantState;
  /** When the action became visible. Set for completed actions. */
  readonly completionTime?: string;
}

/** @internal An instant together with where its file is. */
export interface StoredInstant extends HudiInstant {
  readonly fileName: string;
  /** The completion time is the file's modification time, as in table versions before 8. */
  readonly legacy?: boolean;
  /** Contents taken from the archive. */
  readonly archived?: { readonly metadata?: Uint8Array; readonly plan?: Uint8Array; readonly json?: unknown };
}

const actions: ReadonlySet<string> = new Set([
  'commit', 'deltacommit', 'replacecommit', 'clustering', 'clean', 'compaction', 'logcompaction', 'indexing', 'rollback',
  'savepoint', 'restore', 'schemacommit',
]);

/** @internal */
export function isAction(value: string): value is InstantAction {
  return actions.has(value);
}

const instantPattern = /^(\d+)(?:_(\d+))?\.(\w+)(?:\.(\w+))?$/u;

/** @internal Parses a timeline file name. Undefined for any other file. */
export function parseInstantFile(fileName: string, modifiedAt: number | undefined, zone: TimelineZone): StoredInstant | undefined {
  const match = instantPattern.exec(fileName);
  if (!match) {return undefined;}
  const [, time = '', completion, kind = '', stateText] = match;
  if (kind === 'inflight' && stateText === undefined) {return { time, action: 'commit', state: 'inflight', fileName };}
  if (!isAction(kind) || stateText !== undefined && stateText !== 'requested' && stateText !== 'inflight') {return undefined;}
  if (stateText !== undefined) {return { time, action: kind, state: stateText, fileName };}
  if (completion !== undefined) {return { time, action: kind, state: 'completed', completionTime: completion, fileName };}
  const completionTime = modifiedAt === undefined ? time : formatInstant(new Date(modifiedAt), zone);
  return { time, action: kind, state: 'completed', completionTime, fileName, legacy: true };
}

/** @internal The action a pending instant turns into once it completes. */
export function completedAction(action: InstantAction): InstantAction {
  if (action === 'compaction') {return 'commit';}
  if (action === 'logcompaction') {return 'deltacommit';}
  return action === 'clustering' ? 'replacecommit' : action;
}

/** @internal Zone in which instant times are written: `utc`, or the zone of the machine. */
export type TimelineZone = 'utc' | 'local';

const two = (value: number): string => String(value).padStart(2, '0');

/** @internal Formats a point in time as `yyyyMMddHHmmssSSS`. */
export function formatInstant(date: Date, zone: TimelineZone): string {
  const ms = zone === 'utc' ? date.getUTCMilliseconds() : date.getMilliseconds();
  const parts = zone === 'utc'
    ? [date.getUTCFullYear(), date.getUTCMonth() + 1, date.getUTCDate(), date.getUTCHours(), date.getUTCMinutes(), date.getUTCSeconds()]
    : [date.getFullYear(), date.getMonth() + 1, date.getDate(), date.getHours(), date.getMinutes(), date.getSeconds()];
  const [year = 0, ...rest] = parts;
  return `${String(year).padStart(4, '0')}${rest.map(two).join('')}${String(ms).padStart(3, '0')}`;
}

const timePattern = /^(\d{4})(\d{2})(\d{2})(\d{2})(\d{2})(\d{2})(\d{3})?$/u;

/** @internal The point in time an instant stands for. Undefined for made-up instants such as `001`. */
export function parseInstantTime(time: string, zone: TimelineZone): Date | undefined {
  const match = timePattern.exec(time.length > 17 ? time.slice(0, 17) : time);
  if (!match) {return undefined;}
  const [year = 0, month = 0, day = 0, hour = 0, minute = 0, second = 0] = match.slice(1, 7).map(Number);
  const ms = Number(match[7] ?? 999);
  const date = zone === 'utc'
    ? new Date(Date.UTC(year, month - 1, day, hour, minute, second, ms))
    : new Date(year, month - 1, day, hour, minute, second, ms);
  return Number.isNaN(date.getTime()) ? undefined : date;
}

/** @internal Moves an instant time by some milliseconds. */
export function shiftInstant(time: string, ms: number, zone: TimelineZone): string {
  const date = parseInstantTime(time, zone);
  if (date) {return formatInstant(new Date(date.getTime() + ms), zone);}
  if (!/^\d+$/u.test(time)) {throw invalid(`Invalid instant time: ${JSON.stringify(time)}`);}
  return (BigInt(time) + BigInt(ms)).toString().padStart(17, '0');
}

const looseTime = /^(\d{4})-(\d{2})-(\d{2})(?:[ T](\d{2}):(\d{2})(?::(\d{2})(?:[.,](\d{1,3}))?)?)?$/u;

/**
 * Accepts what people write for a point on the timeline: an instant time (`20250101120000000`), a date
 * (`2025-01-01`), a date with a time (`2025-01-01 12:00:00.123`), an ISO string with a zone, epoch seconds or milliseconds, or a `Date`.
 * @internal
 */
export function toInstantTime(value: string | Date, zone: TimelineZone): string {
  if (value instanceof Date) {
    if (Number.isNaN(value.getTime())) {throw invalid('Invalid Date');}
    return formatInstant(value, zone);
  }
  const text = value.trim();
  if (/^\d+$/u.test(text)) {
    if (text.length === 10 || text.length === 13) {
      return formatInstant(new Date(Number(text) * (text.length === 10 ? 1000 : 1)), zone);
    }
    return text;
  }
  const match = looseTime.exec(text);
  if (match) {
    const [, year = '', month = '', day = '', hour = '00', minute = '00', second = '00', fraction] = match;
    // A time without milliseconds covers its whole second, as in Hudi.
    const ms = fraction === undefined ? (match[4] === undefined ? '000' : '999') : fraction.padEnd(3, '0');
    return `${year}${month}${day}${hour}${minute}${second}${ms}`;
  }
  const date = new Date(text);
  if (Number.isNaN(date.getTime())) {throw invalid(`Not a point in time: ${JSON.stringify(value)}`);}
  return formatInstant(date, zone);
}
