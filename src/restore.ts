import { nextInstant } from './clock.js';
import { requestedDetails } from './commit-metadata.js';
import { HudiError } from './errors.js';
import type { BaseFile, LogFile } from './file-names.js';
import { listDataFiles, listPartitions } from './file-view.js';
import { removeHeartbeat } from './heartbeat.js';
import { IndexBuilder } from './index-build.js';
import { indexedColumn, IndexDefinitions } from './index-definitions.js';
import { withSchema } from './index-update.js';
import { isAction, toInstantTime } from './instant.js';
import type { InstantAction, StoredInstant } from './instant.js';
import { removeMarkers } from './markers.js';
import { METADATA_FOLDER, MetadataPartition } from './metadata-table.js';
import { MetadataWriter } from './metadata-write.js';
import { mapParallel } from './parallel.js';
import { PARTITION_FILE } from './partition-files.js';
import type { TimeInput } from './read-options.js';
import type { RollbackRequest } from './rollback.js';
import { rollbackRecord } from './rollback.js';
import { removeHistory } from './schema-evolution.js';
import { hasColumn } from './secondary-index.js';
import { serviceContext } from './service.js';
import type { ServiceOptions } from './service.js';
import { Settings } from './settings.js';
import { Snapshot } from './snapshot.js';
import { joinKey, removeFiles, removeFolder } from './storage.js';
import type { WritableStorage } from './storage.js';
import { changeTableConfig, METADATA_INFLIGHT_KEY, METADATA_PARTITIONS_KEY } from './table-config.js';
import type { TableConfig } from './table-config.js';
import { isRecord } from './text.js';
import { encodeInstantFile, TimelineWriter } from './timeline-write.js';
import { loadTimeline } from './timeline.js';
import type { Timeline } from './timeline.js';
import { enter, pendingRestore } from './transaction.js';
import type { Opened } from './transaction.js';
import type { WriteContext } from './write-context.js';

/** An instant that the restore takes back. */
type Undone = Pick<StoredInstant, 'time' | 'action'>;

/** What a restore is about to do. */
interface RestorePlan {
  /** The last commit that stays. */
  readonly target: string;
  /** Newest first. */
  readonly undone: readonly Undone[];
}

/** What is called differently once it has completed. */
const completedAction: Partial<Record<InstantAction, InstantAction>> = { compaction: 'commit', logcompaction: 'deltacommit', clustering: 'replacecommit' };

function encodePlan({ target, undone }: RestorePlan): Uint8Array {
  return encodeInstantFile('restorePlan', {
    instantsToRollback: undone.map(({ time, action }) => ({ commitTime: time, action })), version: 2, savepointToRestoreTimestamp: target,
  });
}

function parsePlan(details: unknown): RestorePlan | undefined {
  if (!isRecord(details) || typeof details.savepointToRestoreTimestamp !== 'string' || !Array.isArray(details.instantsToRollback)) {return undefined;}
  const undone = details.instantsToRollback.filter(isRecord).flatMap(({ commitTime, action }) =>
    typeof commitTime === 'string' && typeof action === 'string' && isAction(action) ? [{ time: commitTime, action }] : []);
  return { target: details.savepointToRestoreTimestamp, undone };
}

const newestFirst = (left: Undone, right: Undone): number => left.time < right.time ? 1 : left.time > right.time ? -1 : 0;

/** Undefined when the table is in the wanted state. */
async function planRestore(timeline: Timeline, wanted: string, signal: AbortSignal | undefined): Promise<RestorePlan | undefined> {
  const { config } = timeline;
  const target = timeline.commits.findLast(({ time }) => time <= wanted)?.time;
  if (target === undefined) {throw new HudiError('SNAPSHOT_UNAVAILABLE', `The active timeline has no commit at ${wanted}`);}
  const undone = timeline.writes.filter(({ time }) => time > target).sort(newestFirst);
  if (undone.length === 0) {return undefined;}
  const saved = timeline.of('savepoint', 'completed').find(({ time }) => time > target);
  if (saved) {throw new HudiError('INVALID_OPERATION', `The table has a savepoint at ${saved.time}, after ${target}. Delete it first`);}
  const archive = await timeline.archived();
  if (archive.some(({ time, action }) => time > target && ['commit', 'deltacommit', 'replacecommit'].includes(action))) {
    throw new HudiError('SNAPSHOT_UNAVAILABLE', `Commits after ${target} are in the archive of ${config.name}, so they cannot be taken back`);
  }
  // Fails if a clean took some of the files.
  await (await (await Snapshot.at(timeline, { signal, metadata: false })).before(target, signal)).slices({ signal });
  return { target, undone };
}

async function allFiles(storage: WritableStorage, signal: AbortSignal | undefined): Promise<(BaseFile | LogFile)[]> {
  return (await mapParallel(await listPartitions(storage, signal), 32, (partition) => listDataFiles(storage, partition, signal))).flat();
}

/** Takes instants off the timeline, and their files out of the table, along with partitions that have none left. Returns the files of each one. */
async function undo(timeline: Timeline, storage: WritableStorage, undone: readonly Undone[], signal: AbortSignal | undefined): Promise<ReadonlyMap<string, readonly RollbackRequest[]>> {
  const writer = new TimelineWriter(storage, timeline.config);
  const files = new Map<string, (BaseFile | LogFile)[]>(undone.map(({ time }) => [time, []]));
  const [emptied, kept] = [new Set<string>(), new Set<string>()];
  for (const file of await allFiles(storage, signal)) {
    const own = files.get(file.instant);
    own?.push(file);
    (own ? emptied : kept).add(file.partition);
  }
  await removeHistory(storage, new Set(undone.map(({ time }) => time)));
  const requests = new Map<string, RollbackRequest[]>();
  for (const { time, action } of undone) {
    const known = timeline.writes.find((instant) => instant.time === time && instant.state === 'completed');
    if (known) {await storage.remove(joinKey(timeline.config.timelineFolder, known.fileName));}
    const own = files.get(time) ?? [];
    await removeFiles(storage, own.map(({ path }) => path));
    await removeMarkers(storage, time);
    await removeHeartbeat(storage, time);
    for (const [planned, completed] of Object.entries(completedAction)) {if (completed === action) {await writer.remove(time, planned as InstantAction);}}
    // Of a savepoint that somebody began, or began to delete.
    if (timeline.of('savepoint').some((instant) => instant.time === time)) {await writer.withdraw(time, 'savepoint');}
    await writer.remove(time, action);
    const byGroup = new Map<string, RollbackRequest & { readonly files: string[] }>();
    for (const { partition, fileId, path } of own) {
      const request = byGroup.get(`${partition}\n${fileId}`);
      if (request) {request.files.push(path);} else {byGroup.set(`${partition}\n${fileId}`, { partition, fileId, files: [path] });}
    }
    requests.set(time, [...byGroup.values()]);
  }
  for (const partition of emptied) {if (!kept.has(partition)) {await storage.remove(joinKey(partition, PARTITION_FILE));}}
  return requests;
}

/** Builds the metadata table anew from the files that are left. */
async function rebuildMetadata(
  context: WriteContext, storage: WritableStorage, config: TableConfig, partitions: readonly string[], definitions: IndexDefinitions,
): Promise<void> {
  const { signal, given, merge } = context;
  const next = new Map([[METADATA_PARTITIONS_KEY, partitions.join(',')], [METADATA_INFLIGHT_KEY, '']]);
  const settings = new Settings(config.with(next), given);
  const now = await Snapshot.at(await loadTimeline(storage, config, signal), { metadata: false, signal });
  const starts = await new IndexBuilder(merge, signal).build(partitions, { now, settings, definitions });
  await removeFolder(storage, METADATA_FOLDER);
  await new MetadataWriter(storage, config).create(starts);
  await changeTableConfig(storage, config, next);
}

async function run(context: WriteContext, { storage, timeline, settings }: Opened, to: string): Promise<void> {
  const { signal, onProgress } = context;
  const { config } = timeline;
  const { zone } = config;
  const pending = pendingRestore(timeline);
  const startedAt = Date.now();
  let plan: RestorePlan | undefined;
  let time: string;
  const writer = new TimelineWriter(storage, config);
  if (pending) {
    // The plan can be cut short by a writer that died while it wrote it.
    plan = parsePlan(await requestedDetails(timeline, pending, signal).catch(() => undefined));
    time = pending.time;
    if (!plan && pending.state === 'requested') {
      await writer.remove(time, 'restore');
      return run(context, { storage, settings, timeline: await loadTimeline(storage, config, signal) }, to);
    }
    if (!plan || plan.target !== timeline.commits.findLast((commit) => commit.time <= to)?.time) {
      throw new HudiError('INVALID_OPERATION', `The table is being restored to ${plan?.target ?? 'another state'}. Finish that first`);
    }
  } else {
    plan = await planRestore(timeline, to, signal);
    if (!plan) {return;}
    time = nextInstant(zone, timeline.latestTime);
    await writer.request(time, 'restore', encodePlan(plan));
  }
  onProgress?.({ operation: 'restore', phase: 'removing', filesProcessed: 0 });
  if (pending?.state !== 'inflight') {await writer.start(time, 'restore');}
  const definitions = await IndexDefinitions.load(storage, config, signal);
  const latest = await Snapshot.at(timeline, { metadata: false, signal });
  const { schema } = await latest.before(plan.target, signal);
  const partitions = (config.metadataPartitions.length > 0 ? config.metadataPartitions : config.inflightMetadataPartitions).filter((name) => {
    // An index goes with the column it is on.
    const isOnColumn = name.startsWith(MetadataPartition.secondaryIndex) || name.startsWith(MetadataPartition.expressionIndex);
    return !isOnColumn || hasColumn(schema, indexedColumn(definitions.require(name)));
  });
  // From here on readers list the files.
  const bare = await changeTableConfig(storage, config, new Map([[METADATA_PARTITIONS_KEY, ''], [METADATA_INFLIGHT_KEY, partitions.join(',')]]));
  const next = withSchema(definitions, config, latest.schema, schema, settings);
  if (next.names.length > 0) {await next.save(storage, config);}
  const requests = await undo(timeline, storage, plan.undone, signal);
  if (partitions.length > 0) {await rebuildMetadata(context, storage, bare, partitions, next);}
  const metadata = new Map(plan.undone.map((instant) =>
    [instant.time, [rollbackRecord(storage, time, startedAt, { ...instant, requests: requests.get(instant.time) ?? [] })]] as const));
  await writer.complete(time, 'restore', nextInstant(zone, timeline.latestTime), encodeInstantFile('restore', {
    startRestoreTime: time, timeTakenInMillis: BigInt(Date.now() - startedAt), instantsToRollback: plan.undone.map((instant) => instant.time),
    hoodieRestoreMetadata: metadata, version: 1, restoreInstantInfo: plan.undone.map((instant) => ({ commitTime: instant.time, action: instant.action })),
  }));
}

/** @internal Takes the table back to an earlier state, and every later commit with it. */
export async function restore(context: WriteContext, to: TimeInput, options: ServiceOptions = {}): Promise<void> {
  const own = serviceContext(context, options);
  await enter(own, (opened) => run(own, opened, toInstantTime(to, opened.timeline.config.zone)), { restores: true });
}
