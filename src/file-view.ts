import { commitMetadata, parseCompactionPlan, requestedDetails } from './commit-metadata.js';
import type { CompactionOperation } from './commit-metadata.js';
import { compareLogFiles, parseDataFile } from './file-names.js';
import type { BaseFile, LogFile } from './file-names.js';
import type { StoredInstant } from './instant.js';
import { mapParallel } from './parallel.js';
import type { HudiStorage } from './storage.js';
import type { Timeline } from './timeline.js';

/** @internal A base file with the log files that change it. */
export interface FileSlice {
  readonly partition: string;
  readonly fileId: string;
  /** Instant of the base file, or of the write that started the slice. */
  readonly instant: string;
  readonly base?: BaseFile;
  /** In the order in which they apply. */
  readonly logs: readonly LogFile[];
}

/** @internal The files of a slice that have rows. */
export const filesOf = ({ base, logs }: FileSlice): (BaseFile | LogFile)[] => [...base ? [base] : [], ...logs.filter(({ cdc }) => !cdc)];

/** @internal All slices of a file group, newest first. */
export interface FileGroup {
  readonly partition: string;
  readonly fileId: string;
  readonly slices: readonly FileSlice[];
}

const markerFile = '.hoodie_partition_metadata';

/** @internal Finds a table's partitions by listing its folders. Unpartitioned tables have the one partition ''. */
export async function listPartitions(storage: HudiStorage, signal?: AbortSignal): Promise<string[]> {
  const partitions: string[] = [];
  let pending = [''];
  while (pending.length > 0) {
    const found = await mapParallel(pending, 32, async (folder) => ({ folder, entries: await storage.list(folder, signal) }));
    pending = [];
    for (const { folder, entries } of found) {
      // Not every writer marks the folder of a table without partitions.
      const isPartition = entries.some(({ name, size, directory }) => !directory && (name.startsWith(markerFile) || folder === '' && parseDataFile(folder, name, size)));
      if (isPartition) {partitions.push(folder); continue;}
      for (const { name, directory } of entries) {
        if (directory && name !== '.hoodie') {pending.push(folder === '' ? name : `${folder}/${name}`);}
      }
    }
  }
  return partitions.sort();
}

/** @internal The data files in a partition's folder. */
export async function listDataFiles(storage: HudiStorage, partition: string, signal?: AbortSignal): Promise<(BaseFile | LogFile)[]> {
  const files: (BaseFile | LogFile)[] = [];
  for (const { name, directory, size } of await storage.list(partition, signal)) {
    const file = directory ? undefined : parseDataFile(partition, name, size);
    if (file) {files.push(file);}
  }
  return files;
}

interface SliceBuilder {
  instant: string;
  base?: BaseFile;
  logs: LogFile[];
}

/** @internal Pending compactions, by the file group they rewrite. */
export async function pendingCompactions(
  timeline: Timeline, signal?: AbortSignal,
): Promise<ReadonlyMap<string, CompactionOperation & { readonly instant: string }>> {
  const operations = new Map<string, CompactionOperation & { readonly instant: string }>();
  const pending = timeline.instants.filter(({ action, state }) => action === 'compaction' && state !== 'completed');
  const plans = await Promise.all(pending.map((instant) => requestedDetails(timeline, instant, signal)));
  for (const [index, { time }] of pending.entries()) {
    for (const operation of parseCompactionPlan(plans[index])) {
      operations.set(groupKey(operation.partition, operation.fileId), { ...operation, instant: time });
    }
  }
  return operations;
}

/** @internal */
export function groupKey(partition: string, fileId: string): string {
  return `${partition}\n${fileId}`;
}

/** @internal File groups that completed commits replaced, with the instant that did it. */
export async function replacedGroups(
  timeline: Timeline, signal?: AbortSignal, among: readonly StoredInstant[] = timeline.instants,
): Promise<ReadonlyMap<string, string>> {
  const replaced = new Map<string, string>();
  const instants = among.filter(({ action, state }) => state === 'completed' && (action === 'replacecommit' || action === 'clustering'));
  const commits = await mapParallel(instants, 16, (instant) => commitMetadata(timeline, instant, signal));
  for (const [index, { time }] of instants.entries()) {
    for (const [partition, ids] of commits[index]?.replaced ?? []) {
      for (const id of ids) {
        const key = groupKey(partition, id);
        if (!replaced.has(key)) {replaced.set(key, time);}
      }
    }
  }
  return replaced;
}

/** @internal Sorts a partition's files into groups and slices, and leaves out what never completed. */
export async function fileGroups(
  timeline: Timeline, files: readonly (BaseFile | LogFile)[], compactions: ReadonlyMap<string, { readonly instant: string }>,
): Promise<FileGroup[]> {
  const versionedLogs = timeline.config.version >= 8;
  if (versionedLogs) {await timeline.loadCompletionTimes(new Set(files.flatMap(({ kind, instant }) => kind === 'log' ? [instant] : [])));}
  const groups = new Map<string, { partition: string; fileId: string; slices: Map<string, SliceBuilder>; logs: LogFile[] }>();
  for (const file of files) {
    let group = groups.get(file.fileId);
    if (!group) {
      group = { partition: file.partition, fileId: file.fileId, slices: new Map(), logs: [] };
      groups.set(file.fileId, group);
    }
    if (file.kind === 'log') {group.logs.push(file); continue;}
    // A compaction that is still running may have written its file already.
    if (compactions.get(groupKey(file.partition, file.fileId))?.instant === file.instant) {continue;}
    const known = group.slices.get(file.instant);
    if (known) {known.base = file;} else {group.slices.set(file.instant, { instant: file.instant, base: file, logs: [] });}
  }
  const result: FileGroup[] = [];
  for (const { partition, fileId, slices, logs } of groups.values()) {
    const compaction = compactions.get(groupKey(partition, fileId));
    if (compaction && !slices.has(compaction.instant)) {slices.set(compaction.instant, { instant: compaction.instant, logs: [] });}
    if (versionedLogs) {placeLogs(timeline, slices, logs);} else {
      for (const log of logs) {
        const slice = slices.get(log.instant);
        if (slice) {slice.logs.push(log);} else {slices.set(log.instant, { instant: log.instant, logs: [log] });}
      }
    }
    const ordered = [...slices.values()]
      .filter(({ instant }) => timeline.isCompleted(instant) || instant === compaction?.instant)
      .sort((left, right) => left.instant < right.instant ? 1 : -1)
      .map(({ instant, base, logs: own }): FileSlice => ({ partition, fileId, instant, ...(base && { base }), logs: own.sort(compareLogFiles) }));
    if (ordered.length > 0) {result.push({ partition, fileId, slices: ordered });}
  }
  return result;
}

/** A log file belongs to the newest slice that existed when its commit completed. */
function placeLogs(timeline: Timeline, slices: Map<string, SliceBuilder>, logs: readonly LogFile[]): void {
  const completed: { log: LogFile; completion: string }[] = [];
  for (const log of logs) {
    if (!timeline.isCompleted(log.instant)) {continue;}
    completed.push({ log, completion: timeline.completionTime(log.instant) ?? log.instant });
  }
  completed.sort((left, right) => compareLogFiles(left.log, right.log));
  const [first] = completed;
  if (slices.size === 0 && first) {slices.set(first.log.instant, { instant: first.log.instant, logs: [] });}
  const starts = [...slices.keys()].sort().reverse();
  for (const { log, completion } of completed) {
    const start = starts.find((instant) => instant <= completion) ?? log.instant;
    const slice = slices.get(start);
    if (slice) {slice.logs.push(log); continue;}
    slices.set(start, { instant: start, logs: [log] });
    starts.push(start);
    starts.sort().reverse();
  }
}

/** @internal What a read sees of the table's files. */
export interface ViewOptions {
  /** Only slices that began at or before this instant. */
  readonly until: string;
  /** Only the base files, without the changes in log files. */
  readonly baseOnly?: boolean | undefined;
}

/** @internal The slice of each file group that a reader at some instant sees. */
export function visibleSlices(
  groups: readonly FileGroup[], replaced: ReadonlyMap<string, string>, compactions: ReadonlyMap<string, { readonly instant: string }>,
  { until, baseOnly }: ViewOptions,
): FileSlice[] {
  const visible: FileSlice[] = [];
  for (const { partition, fileId, slices } of groups) {
    const key = groupKey(partition, fileId);
    const gone = replaced.get(key);
    if (gone !== undefined && gone <= until) {continue;}
    const candidates = slices.filter(({ instant }) => instant <= until);
    if (baseOnly) {
      const slice = candidates.find(({ base }) => base !== undefined);
      if (slice) {visible.push({ ...slice, logs: [] });}
      continue;
    }
    const [latest, previous] = candidates;
    if (!latest) {continue;}
    // Writes that arrive during a compaction go to a new slice whose base file does not exist yet.
    if (previous && !latest.base && compactions.get(key)?.instant === latest.instant) {
      visible.push({ ...previous, logs: [...previous.logs, ...latest.logs] });
    } else {visible.push(latest);}
  }
  return visible;
}
