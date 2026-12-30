import { readCommitChanges } from './changes.js';
import type { ChangeOptions, RowChange } from './changes.js';
import { HudiError, invalid } from './errors.js';
import { completedAction, parseInstantTime } from './instant.js';
import type { InstantAction, StoredInstant } from './instant.js';
import type { ReadColumnName } from './read-options.js';
import type { RowMerge } from './scan.js';
import type { Row } from './schema-builder.js';
import type { Snapshot } from './snapshot.js';

export interface ChangeCommit {
  readonly instant: string;
  readonly action: InstantAction;
  readonly completionTime: string;
  /** Epoch milliseconds for calendar instants. */
  readonly completedAtMs: number | null;
}

/** A JSON-serializable position between complete commits on one table. */
export interface ChangeCursor {
  readonly table: string;
  readonly commit: ChangeCommit | null;
}

export interface ChangePageOptions<
  RowType extends object = Row, Columns extends readonly ReadColumnName<RowType>[] = readonly ReadColumnName<RowType>[],
> extends Pick<ChangeOptions<RowType, Columns>, 'columns' | 'onProgress' | 'signal'> {
  /** Start at the beginning, continue a saved page, or mark this snapshot with 'latest'. */
  readonly after?: ChangeCursor | 'latest';
  /** Maximum whole commits, including table services. Defaults to 100. */
  readonly maxCommits?: number;
}

export interface ChangePage<RowType extends object = Row> {
  /** Save this position after consuming and committing the entire page. */
  readonly cursor: ChangeCursor;
  readonly hasMore: boolean;
  readonly commits: readonly ChangeCommit[];
  readonly changes: AsyncIterable<RowChange<RowType>>;
}

function anchorOf(after: ChangePageOptions['after'], name: string): ChangeCommit | null {
  if (after === undefined || after === 'latest') {return null;}
  if (after?.table !== name || after.commit === undefined) {throw invalid('Expected a change cursor for this table');}
  if (after.commit === null) {return null;}
  const commit = { ...after.commit };
  if (typeof commit.instant !== 'string' || !/^\d+$/u.test(commit.instant) || typeof commit.completionTime !== 'string' ||
    typeof commit.action !== 'string') {throw invalid('Invalid change cursor');}
  return commit;
}

/** @internal Plan from the timeline, keeping commit metadata and data files lazy. */
export async function changePage(snapshot: Snapshot, options: ChangePageOptions, merge: RowMerge | undefined): Promise<ChangePage> {
  const { after, maxCommits = 100, signal, columns, onProgress } = options;
  signal?.throwIfAborted();
  if (!Number.isSafeInteger(maxCommits) || maxCommits < 1) {throw invalid('maxCommits must be a positive integer');}
  const { timeline, config } = snapshot;
  const previous = anchorOf(after, config.name);
  if (columns !== undefined && !Array.isArray(columns)) {throw invalid('columns must be a list of different names');}
  const names = columns === undefined ? undefined : [...columns];
  const describe = ({ time, action, completionTime = time }: StoredInstant): ChangeCommit => ({
    instant: time, action: completedAction(action), completionTime,
    completedAtMs: parseInstantTime(completionTime, config.zone)?.getTime() ?? null,
  });
  // Requested times order the commits. Completion times may tie or arrive out of order.
  // Keep only the oldest page after the anchor, even on a long archived timeline.
  const buffer: StoredInstant[] = [];
  let count = 0, found = previous === null;
  let end: ChangeCommit | null = null;
  for await (const item of timeline.commitsBack(snapshot.until)) {
    signal?.throwIfAborted();
    if (after === 'latest') {
      end = describe(item);
      break;
    }
    if (previous && item.time <= previous.instant) {
      const commit = describe(item);
      found = previous.instant === commit.instant && previous.action === commit.action &&
        (config.version < 8 || previous.completionTime === commit.completionTime);
      if (found) {end = commit;}
      break;
    }
    buffer[count++ % maxCommits] = item;
  }
  signal?.throwIfAborted();
  if (!found) {throw new HudiError('SNAPSHOT_UNAVAILABLE', 'The saved change cursor is outside this timeline');}
  const selected = buffer.map((_, i) => buffer[(count - i - 1) % buffer.length] as StoredInstant);
  const commits = selected.map(describe);
  const commit = commits.at(-1) ?? end;
  // A late data write before our position would be invisible to the next page.
  if (commit && timeline.writes.some((item) => item.state !== 'completed' && item.time <= commit.instant &&
    (item.action === 'commit' || item.action === 'deltacommit' || item.action === 'replacecommit'))) {
    throw new HudiError('SNAPSHOT_UNAVAILABLE', 'An earlier write is pending. Refresh the table and retry after it finishes');
  }
  return {
    cursor: { table: config.name, commit }, hasMore: count > selected.length, commits,
    changes: readCommitChanges(snapshot, selected, names, merge, signal, onProgress),
  };
}
