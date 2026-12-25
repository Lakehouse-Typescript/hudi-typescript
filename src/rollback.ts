import { nextInstant } from './clock.js';
import { requestedDetails } from './commit-metadata.js';
import { parseDataFile } from './file-names.js';
import { fileUri, relativePath } from './file-uri.js';
import { listDataFiles, listPartitions } from './file-view.js';
import { HEARTBEAT_FOLDER, hasLiveWriter, isAbandoned, isStale, removeHeartbeat } from './heartbeat.js';
import type { InstantAction, StoredInstant } from './instant.js';
import { isAction } from './instant.js';
import { MARKER_FOLDER, readMarkers, removeMarkers } from './markers.js';
import { MetadataWriter } from './metadata-write.js';
import { mapParallel } from './parallel.js';
import type { Settings } from './settings.js';
import { joinKey } from './storage.js';
import type { WritableStorage } from './storage.js';
import { isRecord } from './text.js';
import { encodeInstantFile, TimelineWriter } from './timeline-write.js';
import type { Timeline } from './timeline.js';

/** @internal Files of a commit that a rollback removes. */
export interface RollbackRequest {
  readonly partition: string;
  readonly fileId: string;
  /** Relative to the table. */
  readonly files: readonly string[];
}

/** @internal */
export interface RollbackPlan {
  readonly time: string;
  readonly action: InstantAction;
  readonly requests: readonly RollbackRequest[];
}

function parsePlan(storage: WritableStorage, value: unknown): RollbackPlan | undefined {
  if (!isRecord(value) || !isRecord(value.instantToRollback)) {return undefined;}
  const { commitTime, action } = value.instantToRollback;
  if (typeof commitTime !== 'string' || typeof action !== 'string' || !isAction(action)) {return undefined;}
  const requests = Array.isArray(value.RollbackRequests) ? value.RollbackRequests.filter(isRecord) : [];
  return {
    time: commitTime, action,
    requests: requests.map(({ partitionPath, fileId, filesToBeDeleted }) => ({
      partition: String(partitionPath ?? ''), fileId: String(fileId ?? ''),
      files: Array.isArray(filesToBeDeleted) ? filesToBeDeleted.map((file) => relativePath(storage, String(file))) : [],
    })),
  };
}

/** @internal The files that a pending commit may have written. */
export async function writtenFiles(storage: WritableStorage, { time, state }: StoredInstant): Promise<RollbackRequest[]> {
  // Nothing is written before the instant is in flight.
  if (state === 'requested') {return [];}
  const requests = new Map<string, RollbackRequest & { files: string[] }>();
  const add = (partition: string, name: string): void => {
    const fileId = parseDataFile(partition, name, 0)?.fileId ?? name.replace(/^\./u, '').split('_')[0] as string;
    const key = `${partition}\n${fileId}`;
    const known = requests.get(key);
    const path = partition === '' ? name : `${partition}/${name}`;
    if (known) {known.files.push(path);} else {requests.set(key, { partition, fileId, files: [path] });}
  };
  const markers = await readMarkers(storage, time);
  if (markers) {
    for (const { path } of markers) {
      const slash = path.lastIndexOf('/');
      add(path.slice(0, Math.max(0, slash)), path.slice(slash + 1));
    }
  } else {
    const partitions = await listPartitions(storage);
    const files = await mapParallel(partitions, 32, async (partition) => listDataFiles(storage, partition));
    for (const { partition, name, instant } of files.flat()) {if (instant === time) {add(partition, name);}}
  }
  return [...requests.values()];
}

/** @internal Writes what a rollback is about to do, so that anyone can finish it. */
export async function requestRollback(timeline: TimelineWriter, time: string, { time: target, action, requests }: RollbackPlan): Promise<void> {
  const { storage } = timeline;
  await timeline.request(time, 'rollback', encodeInstantFile('rollbackPlan', {
    instantToRollback: { commitTime: target, action }, version: 1,
    RollbackRequests: requests.map(({ partition, fileId, files }) => ({
      partitionPath: partition, fileId, latestBaseInstant: target, filesToBeDeleted: files.map((file) => fileUri(storage, file)), logBlocksToBeDeleted: new Map(),
    })),
  }));
}

/** @internal What a finished rollback says about itself. */
export function rollbackRecord(storage: WritableStorage, time: string, startedAt: number, { time: target, action, requests }: RollbackPlan): Record<string, unknown> {
  const partitions = new Map<string, string[]>();
  for (const { partition, files } of requests) {partitions.set(partition, [...partitions.get(partition) ?? [], ...files.map((file) => fileUri(storage, file))]);}
  return {
    startRollbackTime: time, timeTakenInMillis: BigInt(Date.now() - startedAt), totalFilesDeleted: [...partitions.values()].reduce((sum, files) => sum + files.length, 0),
    commitsRollback: [target], instantsRollback: [{ commitTime: target, action }], version: 1,
    partitionMetadata: new Map(Array.from(partitions, ([partition, files]) => [partition, { partitionPath: partition, successDeleteFiles: files, failedDeleteFiles: [] }])),
  };
}

/** @internal Removes the data files and the rows of the metadata table that a commit left. */
export async function removeWrites(timeline: TimelineWriter, { time, requests }: RollbackPlan): Promise<void> {
  const { storage, config } = timeline;
  await mapParallel(requests.flatMap(({ files }) => files), 32, async (file) => storage.remove(file));
  if (config.metadataPartitions.length > 0) {await new MetadataWriter(storage, config).undo(time, config.writtenMetadataPartitions);}
}

/** A process that is killed while it writes to a local disk leaves files that never got their name. */
async function removeUnnamed(storage: WritableStorage, folders: Iterable<string>, settings: Settings): Promise<void> {
  await mapParallel([...folders], 32, async (folder) => {
    const files = (await storage.list(folder)).filter(({ name, modifiedAt }) => /^\.hudi-[0-9a-f-]{36}\.tmp$/u.test(name) && isStale(modifiedAt, settings));
    for (const { name } of files) {await storage.remove(joinKey(folder, name));}
  });
}

/** Carries out a rollback of a pending commit. Doing a part of it again does no harm. */
async function runRollback(timeline: TimelineWriter, time: string, plan: RollbackPlan, after: string, settings: Settings): Promise<void> {
  const { storage, config } = timeline;
  const startedAt = Date.now();
  await removeWrites(timeline, plan);
  await removeUnnamed(storage, new Set(plan.requests.map(({ partition }) => partition)), settings);
  await timeline.remove(plan.time, plan.action);
  await timeline.complete(time, 'rollback', nextInstant(config.zone, after), encodeInstantFile('rollback', rollbackRecord(storage, time, startedAt, plan)));
  await removeMarkers(storage, plan.time);
  await removeHeartbeat(storage, plan.time);
}

/** @internal The commits that pending rollbacks are about, by the time of the rollback. */
export async function pendingRollbacks(timeline: Timeline, storage: WritableStorage, signal?: AbortSignal): Promise<ReadonlyMap<string, RollbackPlan | undefined>> {
  const plans = new Map<string, RollbackPlan | undefined>();
  for (const instant of timeline.of('rollback')) {
    if (instant.state === 'completed') {continue;}
    // The plan can be cut short by a writer that died while it wrote it.
    const details = await requestedDetails(timeline, instant, signal).catch(() => undefined);
    plans.set(instant.time, parsePlan(storage, details));
  }
  return plans;
}

const dataWrites: ReadonlySet<InstantAction> = new Set(['commit', 'deltacommit', 'replacecommit']);

/**
 * @internal Finishes rollbacks that were cut short, and takes back the writes of writers that are gone. Callers hold the table's
 * lock. Says whether the timeline changed.
 */
export async function rollbackFailedWrites(timeline: Timeline, storage: WritableStorage, settings: Settings, signal?: AbortSignal): Promise<boolean> {
  const writer = new TimelineWriter(storage, timeline.config);
  let after = timeline.latestTime;
  let changed = false;
  const targets = new Set<string>();
  for (const [time, plan] of await pendingRollbacks(timeline, storage, signal)) {
    const isInflight = timeline.instants.some((instant) => instant.time === time && instant.state === 'inflight');
    if (!plan) {
      if (!isInflight) {await storage.remove(`${timeline.config.timelineFolder}/${time}.rollback.requested`); changed = true;}
      continue;
    }
    targets.add(plan.time);
    // Completed commits are taken back by whoever asked for it.
    if (!dataWrites.has(plan.action) && plan.action !== 'clustering' || timeline.isCompleted(plan.time) && timeline.has(plan.time)) {continue;}
    if (!isInflight) {await writer.start(time, 'rollback');}
    await runRollback(writer, time, plan, after, settings);
    changed = true;
  }
  for (const instant of timeline.instants) {
    const { time, action, state } = instant;
    if (state === 'completed' || targets.has(time)) {continue;}
    // A plan for clustering keeps others from changing its files, and may wait for its writer as long as none has shown itself.
    const isGone = action === 'clustering' ? await hasLiveWriter(storage, time, settings) === false : dataWrites.has(action) && await isAbandoned(storage, instant, settings);
    if (!isGone) {continue;}
    const plan = { time, action, requests: await writtenFiles(storage, instant) };
    after = nextInstant(timeline.config.zone, after);
    await requestRollback(writer, after, plan);
    await writer.start(after, 'rollback');
    await runRollback(writer, after, plan, after, settings);
    changed = true;
  }
  return changed;
}

/** @internal Removes what writers left that died before their commit began or right after it was done. Callers hold the table's lock. */
export async function removeLitter(timeline: Timeline, storage: WritableStorage, settings: Settings): Promise<void> {
  const pending = new Set(timeline.instants.filter(({ state }) => state !== 'completed').map(({ time }) => time));
  const names = (await Promise.all([HEARTBEAT_FOLDER, MARKER_FOLDER].map((folder) => storage.list(folder)))).flat().map(({ name }) => name);
  for (const time of new Set(names)) {
    if (!/^\d{14,17}$/u.test(time) || pending.has(time) || !await isAbandoned(storage, { time }, settings)) {continue;}
    await removeMarkers(storage, time);
    await removeHeartbeat(storage, time);
  }
}
