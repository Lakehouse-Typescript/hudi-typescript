import { commitMetadata } from './commit-metadata.js';
import { parseInstantTime } from './instant.js';
import type { InstantAction, StoredInstant } from './instant.js';
import { mapParallel } from './parallel.js';
import { SCHEMA_KEY } from './table-schema.js';
import type { Timeline } from './timeline.js';

/** A completed action on the table. */
export interface HudiCommit {
  /** Names the commit. `_hoodie_commit_time` of the rows it wrote is the same. */
  readonly instant: string;
  readonly action: InstantAction;
  /** What the writer did, such as `upsert`, `insert_overwrite` or `cluster`. */
  readonly operation?: string;
  readonly startedAt?: Date;
  readonly completedAt?: Date;
  /** The completion time in the form that `since` and `until` take. */
  readonly completionTime: string;
  readonly rowsInserted: number;
  readonly rowsUpdated: number;
  readonly rowsDeleted: number;
  readonly filesWritten: number;
  readonly bytesWritten: number;
  /** What the writer put next to the commit, such as checkpoints of a stream. */
  readonly extraMetadata: Readonly<Record<string, string>>;
}

export interface HistoryOptions {
  /** The newest so many. */
  readonly limit?: number;
  /** Also returns actions that moved to the archive. */
  readonly archived?: boolean;
  readonly signal?: AbortSignal;
}

const writeActions: ReadonlySet<InstantAction> = new Set(['commit', 'deltacommit', 'replacecommit']);
const ownEntries = new Set([SCHEMA_KEY, 'latest_schema']);

async function describe(timeline: Timeline, instant: StoredInstant, signal?: AbortSignal): Promise<HudiCommit> {
  const { time, action, completionTime = time } = instant;
  const { zone } = timeline.config;
  const metadata = writeActions.has(action) ? await commitMetadata(timeline, instant, signal) : undefined;
  const stats = [...metadata?.stats.values() ?? []].flat();
  const sum = (value: (stat: typeof stats[number]) => number): number => stats.reduce((total, stat) => total + value(stat), 0);
  const [startedAt, completedAt] = [parseInstantTime(time, zone), parseInstantTime(completionTime, zone)];
  const operation = metadata?.operation.toLowerCase();
  return {
    instant: time, action, ...(operation !== undefined && operation !== 'unknown' && { operation }),
    ...(startedAt && { startedAt }), ...(completedAt && { completedAt }), completionTime,
    rowsInserted: sum(({ numInserts }) => numInserts), rowsUpdated: sum(({ numUpdateWrites }) => numUpdateWrites),
    rowsDeleted: sum(({ numDeletes }) => numDeletes), filesWritten: stats.length, bytesWritten: sum(({ totalWriteBytes }) => totalWriteBytes),
    extraMetadata: Object.fromEntries([...metadata?.extra ?? []].filter(([key]) => !ownEntries.has(key))),
  };
}

/** @internal Completed actions, newest first. */
export async function readHistory(timeline: Timeline, until: string, { limit, archived = false, signal }: HistoryOptions = {}): Promise<HudiCommit[]> {
  const active = timeline.instants.filter(({ state }) => state === 'completed');
  const known = new Set(active.map(({ time, action }) => `${time} ${action}`));
  const older = archived ? (await timeline.archived()).filter(({ time, action }) => !known.has(`${time} ${action}`)) : [];
  const instants = [...older, ...active].filter(({ time }) => time <= until).reverse().slice(0, limit);
  return mapParallel(instants, 16, (instant) => describe(timeline, instant, signal));
}
