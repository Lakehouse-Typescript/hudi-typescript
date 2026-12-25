import { commitMetadata, requestedDetails } from './commit-metadata.js';
import type { WriteStat } from './commit-metadata.js';
import { changesGroup } from './draft.js';
import type { Draft } from './draft.js';
import { HudiCommitConflictError } from './errors.js';
import { parseDataFile } from './file-names.js';
import { groupKey, pendingCompactions } from './file-view.js';
import type { StoredInstant } from './instant.js';
import { mapParallel } from './parallel.js';
import { fileIds } from './scan.js';
import { sameType } from './schema.js';
import type { Snapshot } from './snapshot.js';
import { isRecord } from './text.js';
import type { Timeline } from './timeline.js';

/** @internal The file groups that pending clusterings are about to replace. */
export async function pendingClusterings(timeline: Timeline, signal?: AbortSignal): Promise<ReadonlyMap<string, string>> {
  const groups = new Map<string, string>();
  const pending = timeline.instants.filter(({ action, state }) => state !== 'completed' && (action === 'clustering' || action === 'replacecommit'));
  const plans = await mapParallel(pending, 8, (instant) => requestedDetails(timeline, instant, signal));
  for (const [index, { time }] of pending.entries()) {
    const details = plans[index];
    const plan = isRecord(details) && isRecord(details.clusteringPlan) ? details.clusteringPlan : undefined;
    for (const group of Array.isArray(plan?.inputGroups) ? plan.inputGroups as unknown[] : []) {
      for (const slice of isRecord(group) && Array.isArray(group.slices) ? group.slices as unknown[] : []) {
        if (isRecord(slice)) {groups.set(groupKey(String(slice.partitionPath ?? ''), String(slice.fileId ?? '')), time);}
      }
    }
  }
  return groups;
}

interface OtherCommit {
  readonly instant: StoredInstant;
  readonly stats: ReadonlyMap<string, readonly WriteStat[]>;
  readonly replaced: ReadonlyMap<string, readonly string[]>;
  readonly compacts: boolean;
}

/**
 * @internal Finds out whether a commit still fits the table, which others may have changed since the commit began. Callers hold
 * the table's lock, so nothing changes from here on.
 */
export async function checkConflicts(before: Snapshot, now: Snapshot, draft: Draft, own: string, signal?: AbortSignal): Promise<void> {
  const known = new Set(before.timeline.instants.filter(({ state }) => state === 'completed').map(({ time, action }) => `${time} ${action}`));
  const completed = now.timeline.instants.filter(({ time, action, state }) => state === 'completed' && !known.has(`${time} ${action}`));
  const conflict = (what: string, { time }: { readonly time: string }): HudiCommitConflictError =>
    new HudiCommitConflictError(`${what} while commit ${own} was being written, by ${time}. Nothing of ${own} is visible`);
  const undone = completed.find(({ action }) => action === 'restore');
  if (undone) {throw conflict('The table was restored to an earlier state', undone);}
  for (const instant of completed) {
    if (instant.action !== 'rollback') {continue;}
    const details = await requestedDetails(now.timeline, instant, signal);
    const target = isRecord(details) && isRecord(details.instantToRollback) ? details.instantToRollback.commitTime : undefined;
    if (before.timeline.commits.some(({ time }) => time === target)) {throw conflict(`Commit ${String(target)} was rolled back`, instant);}
  }
  const others = await mapParallel(completed.filter(({ time }) => now.timeline.commits.some((commit) => commit.time === time)), 8, async (instant): Promise<OtherCommit> => {
    const { stats, replaced, operation, compacted } = await commitMetadata(now.timeline, instant, signal);
    return { instant, stats, replaced, compacts: instant.action !== 'replacecommit' && (compacted || operation === 'COMPACT' || operation === 'LOG_COMPACT') };
  });
  // Files that go on from an existing base file, and groups that go away.
  const rewritten = new Set<string>();
  const changed = new Set<string>();
  for (const { stat } of draft.files) {
    if (!changesGroup(stat)) {continue;}
    changed.add(groupKey(stat.partitionPath, stat.fileId));
    if (stat.prevBaseFile !== undefined) {rewritten.add(groupKey(stat.partitionPath, stat.fileId));}
  }
  for (const [partition, ids] of draft.replaced ?? []) {for (const id of ids) {changed.add(groupKey(partition, id));}}
  for (const { instant, stats, replaced, compacts } of others) {
    for (const [partition, ids] of replaced) {
      if (ids.some((id) => changed.has(groupKey(partition, id)))) {throw conflict(`File groups of the partition "${partition}" were replaced`, instant);}
    }
    for (const [partition, own_] of stats) {
      // New log files go on top of whatever a compaction made of the older ones.
      const mine = compacts ? rewritten : changed;
      if (own_.some(({ fileId }) => mine.has(groupKey(partition, fileId)))) {throw conflict(`File groups of the partition "${partition}" were changed`, instant);}
      const { overwrites } = draft;
      if (!compacts && own_.length > 0 && (overwrites === 'all' || overwrites?.has(partition))) {throw conflict(`Rows were written to the partition "${partition}"`, instant);}
    }
  }
  const clustering = changed.size > 0 ? await pendingClusterings(now.timeline, signal) : new Map<string, string>();
  const compaction = rewritten.size > 0 ? await pendingCompactions(now.timeline, signal) : new Map<string, { readonly instant: string }>();
  for (const key of changed) {
    const time = clustering.get(key);
    if (time !== undefined && time !== own) {throw conflict('A clustering of the same file groups is pending', { time });}
    const compacting = rewritten.has(key) ? compaction.get(key) : undefined;
    if (compacting) {throw conflict('A compaction of the same file groups was scheduled', { time: compacting.instant });}
  }
  const writers = others.filter(({ compacts }) => !compacts);
  if (writers.length === 0) {return;}
  const last = (writers.at(-1) as OtherCommit).instant;
  const sameColumns = before.schema.fields.length === now.schema.fields.length || before.instant === undefined && before.schema.fields.length === 0;
  if (!sameColumns || !before.schema.fields.every(({ name, type, nullable }, index) => {
    const field = now.schema.fields[index];
    return field?.name === name && field.nullable === nullable && sameType(field.type, type);
  })) {throw conflict('The columns of the table were changed', last);}
  const touched = fileIds(writers.flatMap(({ stats }) => [...stats]));
  if (await draft.clashes?.(now, touched)) {throw conflict('Rows with the same keys were inserted', last);}
}

/** @internal The name of a file that a write stat is about. */
export function statFileName({ path }: Pick<WriteStat, 'path'>): string {
  return path.slice(path.lastIndexOf('/') + 1);
}

/** @internal */
export function isLogStat(stat: WriteStat): boolean {
  return parseDataFile(stat.partitionPath, statFileName(stat), 0)?.kind === 'log';
}
