import { encodeClean, encodeCleanPlan, parseCleanPlan, SAVEPOINTS_KEY } from './clean-plan.js';
import type { CleanPlan } from './clean-plan.js';
import { nextInstant } from './clock.js';
import { commitMetadata, instantDetails, requestedDetails } from './commit-metadata.js';
import type { CommitMetadata } from './commit-metadata.js';
import { isLogStat } from './conflicts.js';
import { invalid } from './errors.js';
import { expressionRemovals } from './expression-index.js';
import { groupKey } from './file-view.js';
import type { FileGroup, FileSlice } from './file-view.js';
import { IndexDefinitions } from './index-definitions.js';
import { removalChanges, statisticsFields } from './index-update.js';
import { formatInstant, shiftInstant } from './instant.js';
import type { StoredInstant } from './instant.js';
import { MetadataTable } from './metadata-table.js';
import { MetadataWriter } from './metadata-write.js';
import { mapParallel } from './parallel.js';
import { PARTITION_FILE } from './partition-files.js';
import { savedFiles } from './savepoints.js';
import { serviceContext } from './service.js';
import type { ServiceOptions } from './service.js';
import type { Settings } from './settings.js';
import { Snapshot } from './snapshot.js';
import { joinKey, removeFiles, requireWritable } from './storage.js';
import { entriesOf, isRecord } from './text.js';
import { TimelineWriter } from './timeline-write.js';
import type { Timeline } from './timeline.js';
import { enter } from './transaction.js';
import type { WriteContext } from './write-context.js';

/** Says which older files stay. Without any of these, they are those that the last 10 commits need. */
export interface CleanOptions extends ServiceOptions {
  /** Keeps the files that the last so many commits need. The table can still be read as it was at each of them. */
  readonly retainCommits?: number;
  /** Keeps the files that the commits of the last so many hours need. */
  readonly retainHours?: number;
  /** Keeps so many versions of each file. */
  readonly retainVersions?: number;
}

const setting = {
  policy: 'hoodie.clean.policy', commits: 'hoodie.clean.commits.retained', hours: 'hoodie.clean.hours.retained', versions: 'hoodie.clean.fileversions.retained',
} as const;

const olderNames: Readonly<Record<string, string>> = {
  [setting.policy]: 'hoodie.cleaner.policy', [setting.commits]: 'hoodie.cleaner.commits.retained', [setting.hours]: 'hoodie.cleaner.hours.retained',
  [setting.versions]: 'hoodie.cleaner.fileversions.retained',
};

function cleanSettings({ retainCommits, retainHours, retainVersions }: CleanOptions): Record<string, string | number> {
  const given = [
    ['KEEP_LATEST_COMMITS', setting.commits, retainCommits], ['KEEP_LATEST_BY_HOURS', setting.hours, retainHours], ['KEEP_LATEST_FILE_VERSIONS', setting.versions, retainVersions],
  ] as const;
  const [first, second] = given.filter(([, , value]) => value !== undefined);
  if (second) {throw invalid('Give only one of retainCommits, retainHours and retainVersions');}
  return first ? { [setting.policy]: first[0], [first[1]]: first[2] as number } : {};
}

type Policy = 'KEEP_LATEST_COMMITS' | 'KEEP_LATEST_BY_HOURS' | 'KEEP_LATEST_FILE_VERSIONS';

const numberOf = (settings: Settings, name: string, fallback: number, least: number): number =>
  settings.number(settings.get(name) === undefined ? olderNames[name] ?? name : name, fallback, least);

function policyOf(settings: Settings): Policy {
  const policy = (settings.get(setting.policy) ?? settings.get(olderNames[setting.policy] as string) ?? 'KEEP_LATEST_COMMITS').toUpperCase();
  if (policy !== 'KEEP_LATEST_COMMITS' && policy !== 'KEEP_LATEST_BY_HOURS' && policy !== 'KEEP_LATEST_FILE_VERSIONS') {
    throw invalid(`${setting.policy} is KEEP_LATEST_COMMITS, KEEP_LATEST_BY_HOURS or KEEP_LATEST_FILE_VERSIONS`);
  }
  return policy;
}

/** @internal The first commit that a writer which is still at work may have to look at. */
export function firstUnseen(timeline: Timeline): { readonly pending: StoredInstant; readonly commit: StoredInstant | undefined } | undefined {
  const pending = timeline.writes.find(({ state }) => state !== 'completed');
  if (!pending) {return undefined;}
  const { commits } = timeline;
  const before = commits.findLast(({ time }) => time < pending.time);
  const later = commits.find(({ time, completionTime = time }) => completionTime > pending.time);
  return { pending, commit: before && later && later.time < before.time ? later : before };
}

/** @internal The first commit whose files all stay. Undefined if every file stays, or if versions are counted. */
export function earliestRetained(timeline: Timeline, settings: Settings): StoredInstant | undefined {
  const policy = policyOf(settings);
  if (policy === 'KEEP_LATEST_FILE_VERSIONS') {return undefined;}
  const { commits, config: { zone } } = timeline;
  let earliest: StoredInstant | undefined;
  if (policy === 'KEEP_LATEST_COMMITS') {
    const retained = numberOf(settings, setting.commits, 10, 1);
    earliest = commits.length > retained ? commits.at(-retained) : undefined;
  } else {
    const start = shiftInstant(formatInstant(new Date(), zone), -numberOf(settings, setting.hours, 24, 0) * 3_600_000, zone);
    earliest = commits.find(({ time }) => time >= start) ?? commits.at(-1);
  }
  const unseen = earliest && firstUnseen(timeline);
  return unseen && !(unseen.commit && unseen.commit.time >= (earliest as StoredInstant).time) ? unseen.commit : earliest;
}

/** Partitions in which a commit left older files behind. */
function outdated({ stats, replaced, operation }: CommitMetadata): string[] {
  const isRewrite = (stat: Parameters<typeof isLogStat>[0] & { readonly prevCommit?: string | undefined }): boolean =>
    !isLogStat(stat) && (operation === 'COMPACT' || (stat.prevCommit ?? 'null') !== 'null');
  return [
    ...Array.from(stats).filter(([, own]) => own.some(isRewrite)).map(([partition]) => partition),
    ...Array.from(replaced).filter(([, ids]) => ids.length > 0).map(([partition]) => partition),
  ];
}

/** Where a clean has to look. */
interface CleanScope {
  readonly policy: Policy;
  readonly earliest?: StoredInstant | undefined;
  /** Undefined for all of them. */
  readonly partitions: ReadonlySet<string> | undefined;
}

/** @internal What there may be to clean. Undefined when there is nothing, which mostly takes no more than a look at the timeline. */
export async function cleanScope(timeline: Timeline, settings: Settings, signal?: AbortSignal): Promise<CleanScope | undefined> {
  const policy = policyOf(settings);
  if (policy === 'KEEP_LATEST_FILE_VERSIONS') {return { policy, partitions: undefined };}
  const earliest = earliestRetained(timeline, settings);
  if (!earliest) {return undefined;}
  const last = timeline.of('clean', 'completed').at(-1);
  const details = last && await instantDetails(timeline, last, signal);
  const since = isRecord(details) && typeof details.earliestCommitToRetain === 'string' ? details.earliestCommitToRetain.trim() : '';
  const saved = isRecord(details) ? String(new Map(entriesOf(details.extraMetadata)).get(SAVEPOINTS_KEY) ?? '') : '';
  const kept = new Set(timeline.of('savepoint', 'completed').map(({ time }) => time));
  const isIncremental = settings.flag('hoodie.clean.incremental.enabled', true) && since !== '' && since >= timeline.start && saved.split(',').every((time) => time === '' || kept.has(time));
  if (!isIncremental) {return { policy, earliest, partitions: undefined };}
  const commits = await mapParallel(timeline.commits.filter(({ time }) => time >= since && time < earliest.time), 16, (instant) => commitMetadata(timeline, instant, signal));
  const partitions = new Set(commits.flatMap(outdated));
  return partitions.size > 0 ? { policy, earliest, partitions } : undefined;
}

const namesOf = ({ base, logs }: FileSlice): string[] => [...base ? [base.name] : [], ...logs.map(({ name }) => name)];

async function planClean(snapshot: Snapshot, settings: Settings, signal?: AbortSignal): Promise<CleanPlan | undefined> {
  const { timeline } = snapshot;
  const scope = await cleanScope(timeline, settings, signal);
  if (!scope) {return undefined;}
  const { policy, earliest } = scope;
  const savepoints = timeline.of('savepoint', 'completed');
  const [{ replaced, compactions }, saved, partitions] = await Promise.all([
    snapshot.changedGroups(signal), savedFiles(timeline, savepoints, signal), scope.partitions ? [...scope.partitions] : snapshot.partitions(signal),
  ]);
  const versions = numberOf(settings, setting.versions, 3, 1);
  const expired = ({ partition, fileId, slices }: FileGroup): readonly FileSlice[] => {
    const key = groupKey(partition, fileId);
    const gone = replaced.get(key);
    if (gone !== undefined) {return !earliest || gone < earliest.time ? slices : [];}
    const compaction = compactions.get(key);
    const free = slices.filter(({ instant }) => !compaction || instant < compaction.baseInstant);
    if (!earliest) {return free.slice(Math.max(0, versions - (compaction ? 1 : 0)));}
    const last = slices.find(({ instant }) => instant < earliest.time);
    return free.filter((slice) => slice.instant < earliest.time && slice !== last && slice !== slices[0]);
  };
  const files = new Map<string, string[]>();
  const empty: string[] = [];
  const isQuiet = timeline.writes.every(({ state }) => state === 'completed');
  for (const partition of partitions) {
    const groups = await snapshot.fileGroups([partition], signal);
    const names = groups.flatMap(expired).filter((slice) => !namesOf(slice).some((name) => saved.has(joinKey(partition, name)))).flatMap(namesOf);
    if (names.length > 0) {files.set(partition, names);}
    if (partition !== '' && isQuiet && names.length === groups.reduce((sum, { slices }) => sum + slices.flatMap(namesOf).length, 0)) {empty.push(partition);}
  }
  if (files.size === 0 && empty.length === 0) {return undefined;}
  return {
    policy, earliest, lastCommit: timeline.commits.at(-1)?.time ?? '', files, partitions: empty,
    extra: new Map(savepoints.length > 0 ? [[SAVEPOINTS_KEY, savepoints.map(({ time }) => time).join(',')]] : []),
  };
}

interface Task {
  readonly time: string;
  readonly plan: CleanPlan;
  readonly isNew: boolean;
}

/** Takes up a clean that another writer left, or makes a plan for a new one. */
function nextTask(context: WriteContext): Promise<Task | undefined> {
  const { signal } = context;
  return enter(context, async ({ storage, timeline, settings }) => {
    const { config } = timeline;
    const writer = new TimelineWriter(storage, config);
    for (const instant of timeline.of('clean')) {
      const { time, state } = instant;
      if (state === 'completed') {continue;}
      const plan = parseCleanPlan(storage, await requestedDetails(timeline, instant, signal).catch(() => undefined));
      // The writer died while it wrote the plan.
      if (!plan) {await writer.remove(time, 'clean'); continue;}
      if (state === 'requested') {await writer.start(time, 'clean', encodeCleanPlan(storage, plan));}
      return { time, plan, isNew: false };
    }
    const plan = await planClean(await Snapshot.at(timeline, { signal }), settings, signal);
    if (!plan) {return undefined;}
    const time = nextInstant(config.zone, timeline.latestTime);
    const contents = encodeCleanPlan(storage, plan);
    await writer.request(time, 'clean', contents);
    await writer.start(time, 'clean', contents);
    return { time, plan, isNew: true };
  });
}

/** Records that the files of a plan are gone. */
function finish(context: WriteContext, { time, plan }: Task, startedAt: number): Promise<void> {
  const { signal } = context;
  return enter(context, async ({ storage, timeline, settings }) => {
    // Another writer may have done the same work.
    if (timeline.of('clean').find((instant) => instant.time === time)?.state !== 'inflight') {return;}
    const { config } = timeline;
    const [now, metadata, definitions] = await Promise.all([
      Snapshot.at(timeline, { signal }), MetadataTable.open(timeline, signal, true), IndexDefinitions.load(storage, config, signal),
    ]);
    const { schema } = now;
    const isQuiet = timeline.writes.every(({ state }) => state === 'completed');
    const dropped = new Set<string>();
    for (const partition of isQuiet ? plan.partitions : []) {
      const removed = new Set(plan.files.get(partition));
      const groups = partition === '' ? [] : await now.fileGroups([partition], signal);
      if (partition !== '' && groups.every(({ slices }) => slices.flatMap(namesOf).every((name) => removed.has(name)))) {dropped.add(partition);}
    }
    if (metadata) {
      const changes = [
        ...removalChanges(plan.files, dropped, metadata, statisticsFields(config, schema, definitions, settings), time),
        ...expressionRemovals(plan.files, definitions, metadata, time),
      ];
      await new MetadataWriter(storage, config).commit(time, changes, metadata);
    }
    await new TimelineWriter(storage, config).complete(time, 'clean', nextInstant(config.zone, timeline.latestTime), encodeClean(time, startedAt, plan, dropped));
    for (const partition of dropped) {
      if (storage.removeDirectory) {await storage.removeDirectory(partition);} else {await storage.remove(joinKey(partition, PARTITION_FILE));}
    }
  });
}

/** @internal Removes files that no reader needs any more. */
export async function clean(context: WriteContext, options: CleanOptions = {}): Promise<void> {
  const own = serviceContext(context, { ...cleanSettings(options), ...options });
  const { signal, onProgress } = own;
  onProgress?.({ operation: 'clean', phase: 'planning', filesProcessed: 0 });
  for (let task = await nextTask(own); task; task = task.isNew ? undefined : await nextTask(own)) {
    const startedAt = Date.now();
    const paths = Array.from(task.plan.files, ([partition, names]) => names.map((name) => joinKey(partition, name))).flat();
    await removeFiles(requireWritable(context.storage), paths, signal, (filesProcessed) => onProgress?.({ operation: 'clean', phase: 'removing', filesProcessed, filesTotal: paths.length }));
    await finish(own, task, startedAt);
  }
}
