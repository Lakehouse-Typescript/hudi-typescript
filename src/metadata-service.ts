import { archiveSize, moveToArchive } from './archiving.js';
import { encodeClean, encodeCleanPlan, parseCleanPlan } from './clean-plan.js';
import type { CleanPlan } from './clean-plan.js';
import { nextInstant } from './clock.js';
import { parseCompactionPlan, requestedDetails } from './commit-metadata.js';
import type { WriteStat } from './commit-metadata.js';
import { compactionPlan, filesOfPlan } from './compaction.js';
import { baseFileName } from './file-names.js';
import { fileGroups, listDataFiles, pendingCompactions } from './file-view.js';
import type { FileGroup, FileSlice } from './file-view.js';
import { MetadataTable } from './metadata-table.js';
import { encodeIndexFile, indexStat, MetadataWriter, token } from './metadata-write.js';
import { mapParallel } from './parallel.js';
import type { Settings } from './settings.js';
import { joinKey, removeFiles } from './storage.js';
import type { WritableStorage } from './storage.js';
import { encodeCommit, noCommitDetails } from './timeline-write.js';
import type { Timeline } from './timeline.js';

/** @internal Whether the metadata table has more log files than reads should have to go through. */
export function isCompactionDue(metadata: Timeline, settings: Settings): boolean {
  const last = metadata.of('commit', 'completed').at(-1);
  const deltas = metadata.of('deltacommit', 'completed').filter(({ time, completionTime = time }) => !last || completionTime > last.time);
  return deltas.length >= settings.number('hoodie.metadata.compact.max.delta.commits', 10, 1) || metadata.of('compaction').some(({ state }) => state !== 'completed');
}

const namesOf = ({ base, logs }: FileSlice): string[] => [...base ? [base.name] : [], ...logs.map(({ name }) => name)];

/** The upkeep of a metadata table, which is a table itself. Callers hold the lock of the table that it belongs to. */
class MetadataService {
  private readonly writer: MetadataWriter;

  constructor(storage: WritableStorage, private readonly data: Timeline, private readonly settings: Settings, private readonly signal?: AbortSignal) {
    this.writer = new MetadataWriter(storage, data.config);
  }

  private open(): Promise<MetadataTable | undefined> {return MetadataTable.open(this.data, this.signal);}

  private async groups({ timeline, partitions }: MetadataTable): Promise<FileGroup[]> {
    const compactions = await pendingCompactions(timeline, this.signal);
    return (await mapParallel(partitions, 8, async (partition) => fileGroups(timeline, await listDataFiles(timeline.storage, partition, this.signal), compactions))).flat();
  }

  async run(): Promise<Timeline | undefined> {
    let table = await this.open();
    if (!table) {return undefined;}
    const { timeline } = table;
    // Rows of a commit that is not complete would end up in a base file, where nobody can tell them apart.
    const isUnsettled = timeline.instants.some(({ time, action, state }) => action === 'deltacommit' && (state !== 'completed' || !table?.counts(time)) || action === 'logcompaction' && state !== 'completed');
    if (isUnsettled) {return timeline;}
    for (const instant of timeline.of('compaction')) {
      const plan = instant.state === 'completed' ? [] : parseCompactionPlan(await requestedDetails(timeline, instant, this.signal));
      if (plan.length === 0) {continue;}
      const slices = await this.groups(table);
      await this.compact(table, instant.time, plan.map((operation) => filesOfPlan(slices, operation)), instant.state === 'requested');
      table = await this.open() as MetadataTable;
    }
    if (isCompactionDue(table.timeline, this.settings)) {
      const slices = (await mapParallel(table.partitions, 8, (partition) => (table as MetadataTable).groups(partition))).flat().filter(({ logs }) => logs.length > 0);
      if (slices.length > 0) {
        const instant = nextInstant(this.writer.config.zone, table.timeline.latestTime);
        await this.writer.timeline.request(instant, 'compaction', await compactionPlan(table.timeline, slices));
        await this.compact(table, instant, slices, true);
        table = await this.open() as MetadataTable;
      }
      await this.clean(table);
      table = await this.open() as MetadataTable;
      await this.archive(table.timeline);
    }
    return table.timeline;
  }

  private async compact(table: MetadataTable, instant: string, slices: readonly FileSlice[], isNew: boolean): Promise<void> {
    const { storage, timeline, config } = this.writer;
    if (isNew) {await timeline.start(instant, 'compaction');}
    const stats = new Map<string, WriteStat[]>();
    await mapParallel(slices, 2, async (slice) => {
      const { partition, fileId, base, logs } = slice;
      const entries = await table.contents(slice);
      const name = baseFileName(fileId, token, instant, 'hfile');
      const contents = await encodeIndexFile(entries);
      await storage.replace(`${partition}/${name}`, contents);
      const own = stats.get(partition) ?? [];
      stats.set(partition, own);
      own.push({
        ...indexStat(partition, fileId, name, contents.length, entries.length), numInserts: 0, numUpdateWrites: entries.length, prevCommit: slice.instant,
        ...(base && { prevBaseFile: base.name }), totalLogFilesCompacted: logs.length, totalLogSizeCompacted: logs.reduce((sum, { size }) => sum + size, 0),
      });
    });
    await timeline.complete(instant, 'commit', nextInstant(config.zone, instant), encodeCommit('commit', { ...noCommitDetails, operation: 'COMPACT', compacted: true, stats }));
  }

  /** Keeps two versions of each file group, because readers may still be at the older one. */
  private async clean(table: MetadataTable): Promise<void> {
    const { storage, timeline: writer, config } = this.writer;
    const { timeline } = table;
    const run = async (time: string, plan: CleanPlan): Promise<void> => {
      const startedAt = Date.now();
      await removeFiles(storage, Array.from(plan.files, ([partition, names]) => names.map((name) => joinKey(partition, name))).flat(), this.signal);
      await writer.complete(time, 'clean', nextInstant(config.zone, timeline.latestTime), encodeClean(time, startedAt, plan, new Set()));
    };
    for (const instant of timeline.of('clean')) {
      if (instant.state === 'completed') {continue;}
      const plan = parseCleanPlan(storage, await requestedDetails(timeline, instant, this.signal).catch(() => undefined));
      if (plan) {await run(instant.time, plan);} else {await writer.remove(instant.time, 'clean');}
    }
    const files = new Map<string, string[]>();
    for (const { partition, slices } of await this.groups(table)) {
      const names = slices.slice(2).flatMap(namesOf);
      if (names.length > 0) {files.set(partition, [...files.get(partition) ?? [], ...names]);}
    }
    if (files.size === 0) {return;}
    const plan = { policy: 'KEEP_LATEST_FILE_VERSIONS', lastCommit: timeline.commits.at(-1)?.time ?? '', files, partitions: [], extra: new Map() };
    const time = nextInstant(config.zone, timeline.latestTime);
    const contents = encodeCleanPlan(storage, plan);
    await writer.request(time, 'clean', contents);
    await writer.start(time, 'clean', contents);
    await run(time, plan);
  }

  private async archive(timeline: Timeline): Promise<void> {
    const { min, max } = archiveSize(this.settings);
    // Commits whose log files are not compacted yet decide about what readers see.
    const compactions = timeline.of('commit', 'completed');
    const oldest = this.data.instants.find(({ action, state }) => action !== 'savepoint' && action !== 'clean' && action !== 'rollback' || state !== 'completed');
    const before = [compactions.at(-2)?.time ?? compactions.at(-1)?.time, oldest?.time].filter((time) => time !== undefined).sort()[0];
    await moveToArchive(this.writer.storage, timeline, this.settings, { min: min + 1, max: max + 1, before }, this.signal);
  }
}

/** @internal Compacts, cleans and archives the metadata table where it is due. Returns its timeline. Callers hold the table's lock. */
export function serviceMetadata(storage: WritableStorage, data: Timeline, settings: Settings, signal?: AbortSignal): Promise<Timeline | undefined> {
  return new MetadataService(storage, data, settings, signal).run();
}
