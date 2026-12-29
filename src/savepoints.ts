import { nextInstant } from './clock.js';
import { instantDetails } from './commit-metadata.js';
import { HudiError, invalid } from './errors.js';
import { parseInstantTime, toInstantTime } from './instant.js';
import type { StoredInstant } from './instant.js';
import { mapParallel } from './parallel.js';
import type { TimeInput } from './read-options.js';
import { serviceContext } from './service.js';
import type { ServiceOptions } from './service.js';
import { Snapshot } from './snapshot.js';
import { joinKey } from './storage.js';
import { entriesOf, isRecord } from './text.js';
import { encodeInstantFile, TimelineWriter } from './timeline-write.js';
import type { Timeline } from './timeline.js';
import { enter } from './transaction.js';
import type { WriteContext } from './write-context.js';

export interface SavepointOptions extends ServiceOptions {
  /** The commit to keep, as an instant or a time. Defaults to the last one. */
  readonly at?: TimeInput;
  readonly comment?: string;
  /** Who made it. */
  readonly user?: string;
}

/** A commit whose files stay until the savepoint is deleted. The table can be restored to it. */
export interface HudiSavepoint {
  /** The instant of the commit. */
  readonly instant: string;
  /** When the savepoint was made. */
  readonly createdAt: Date;
  readonly user: string;
  readonly comment: string;
}

const partitionsOf = (details: unknown): readonly (readonly [string, readonly string[]])[] =>
  entriesOf(isRecord(details) ? details.partitionMetadata : undefined).map(([partition, entry]) =>
    [partition, isRecord(entry) && Array.isArray(entry.savepointDataFile) ? entry.savepointDataFile.map(String) : []] as const);

/** @internal The paths of the files that savepoints keep. */
export async function savedFiles(timeline: Timeline, savepoints: readonly StoredInstant[], signal?: AbortSignal): Promise<ReadonlySet<string>> {
  const details = await mapParallel(savepoints, 8, (instant) => instantDetails(timeline, instant, signal));
  return new Set(details.flatMap(partitionsOf).flatMap(([partition, names]) => names.map((name) => joinKey(partition, name.slice(name.lastIndexOf('/') + 1)))));
}

/** @internal */
export async function listSavepoints(timeline: Timeline, signal?: AbortSignal): Promise<HudiSavepoint[]> {
  return mapParallel(timeline.of('savepoint', 'completed'), 8, async (instant) => {
    const details = await instantDetails(timeline, instant, signal);
    const { savepointedBy = '', savepointedAt, comments = '' } = isRecord(details) ? details : {};
    const text = (value: unknown): string => typeof value === 'string' ? value : '';
    const createdAt = parseInstantTime(instant.completionTime ?? instant.time, timeline.config.zone)
      ?? new Date(typeof savepointedAt === 'bigint' || typeof savepointedAt === 'number' ? Number(savepointedAt) : 0);
    return { instant: instant.time, createdAt, user: text(savepointedBy), comment: text(comments) };
  });
}

/** @internal */
export async function savepoint(context: WriteContext, { at, comment = '', user = '', ...options }: SavepointOptions = {}): Promise<void> {
  const target = at instanceof Date ? new Date(at) : at;
  const own = serviceContext(context, options);
  const { signal } = own;
  await enter(own, async ({ storage, timeline }) => {
    const { config } = timeline;
    const { zone } = config;
    const wanted = target === undefined ? undefined : toInstantTime(target, zone);
    const commit = timeline.commits.findLast(({ time }) => wanted === undefined || time <= wanted);
    if (!commit) {throw new HudiError('SNAPSHOT_UNAVAILABLE', wanted === undefined ? 'The table has no commit yet' : `The table has no commit at ${wanted}`);}
    const { time } = commit;
    if (timeline.of('savepoint', 'completed').some((other) => other.time === time)) {throw invalid(`The commit ${time} has a savepoint already`);}
    const latest = await Snapshot.at(timeline, { signal });
    // Fails if a clean took some of the files.
    const slices = await (time === latest.instant ? latest : await latest.before(time, signal)).slices({ signal });
    const files = new Map<string, string[]>();
    for (const { partition, base, logs } of slices) {
      const names = files.get(partition) ?? [];
      files.set(partition, names);
      names.push(...base ? [base.name] : [], ...logs.filter(({ instant }) => instant <= time).map(({ name }) => name));
    }
    const writer = new TimelineWriter(storage, config);
    if (!timeline.of('savepoint').some((other) => other.time === time)) {await writer.start(time, 'savepoint');}
    await writer.complete(time, 'savepoint', nextInstant(zone, timeline.latestTime), encodeInstantFile('savepoint', {
      savepointedBy: user, savepointedAt: BigInt(Date.now()), comments: comment, version: 1,
      partitionMetadata: new Map(Array.from(files, ([partition, savepointDataFile]) => [partition, { partitionPath: partition, savepointDataFile }])),
    }));
  });
}

/** @internal The savepoint that a caller names. */
export function findSavepoint(timeline: Timeline, at: TimeInput): StoredInstant {
  const time = toInstantTime(at, timeline.config.zone);
  const found = timeline.of('savepoint', 'completed').find((instant) => instant.time === time || time.length === 17 && time.endsWith('999') && instant.time.slice(0, 14) === time.slice(0, 14));
  if (!found) {throw new HudiError('SNAPSHOT_UNAVAILABLE', `The table has no savepoint at ${time}`);}
  return found;
}

/** @internal */
export async function deleteSavepoint(context: WriteContext, at: TimeInput, options: ServiceOptions = {}): Promise<void> {
  const target = at instanceof Date ? new Date(at) : at;
  await enter(serviceContext(context, options), async ({ storage, timeline }) => {
    const { time, fileName } = findSavepoint(timeline, target);
    await storage.remove(joinKey(timeline.config.timelineFolder, fileName));
    await new TimelineWriter(storage, timeline.config).withdraw(time, 'savepoint');
  });
}
