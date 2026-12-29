import { BaseFileFormat } from './base-file-write.js';
import { sourceUris } from './bootstrap.js';
import { parseCompactionPlan } from './commit-metadata.js';
import type { CompactionOperation } from './commit-metadata.js';
import { pendingClusterings } from './conflicts.js';
import { GroupWriter } from './data-writer.js';
import type { WrittenFile } from './draft.js';
import { corrupt } from './errors.js';
import { groupKey, pendingCompactions } from './file-view.js';
import type { FileGroup, FileSlice } from './file-view.js';
import { statisticsFields } from './index-update.js';
import { mapParallel } from './parallel.js';
import { partitionFolders } from './partition-names.js';
import type { Row } from './schema-builder.js';
import { pendingPlans, perform, schedule, serviceContext, takeOver } from './service.js';
import type { Planning, PlanWork, ServiceOptions } from './service.js';
import type { Snapshot } from './snapshot.js';
import { encodeInstantFile } from './timeline-write.js';
import type { Timeline } from './timeline.js';
import type { Transaction } from './transaction.js';
import type { WriteContext } from './write-context.js';
import { capturePartitions } from './write-inputs.js';

export interface CompactOptions<WriteRow extends object = Row> extends ServiceOptions {
  /** Only these partitions, given as folder names or as objects with the partition columns. */
  readonly partitions?: Iterable<string | Partial<WriteRow>>;
}

const megabyte = 1 << 20;

/** @internal Sizes of a slice's files, in the form in which plans carry them. */
export function sliceMetrics({ base, logs }: FileSlice): Map<string, number> {
  const logBytes = logs.reduce((sum, { size }) => sum + size, 0);
  const read = Math.floor((logBytes + (base?.size ?? 0)) / megabyte);
  const written = Math.floor((base?.size ?? 0) / megabyte);
  return new Map([
    ['TOTAL_LOG_FILES', logs.length], ['TOTAL_IO_MB', read + written], ['TOTAL_IO_READ_MB', read], ['TOTAL_LOG_FILES_SIZE', logBytes], ['TOTAL_IO_WRITE_MB', written],
  ]);
}

/** @internal The file of a requested compaction. */
export async function compactionPlan(timeline: Timeline, slices: readonly FileSlice[], signal?: AbortSignal): Promise<Uint8Array> {
  const sources = await sourceUris(timeline, slices, signal);
  return encodeInstantFile('compactionPlan', {
    operations: slices.map((slice) => ({
      baseInstantTime: slice.instant, deltaFilePaths: slice.logs.map(({ name }) => name), dataFilePath: slice.base?.name ?? null, fileId: slice.fileId,
      partitionPath: slice.partition, metrics: sliceMetrics(slice), bootstrapFilePath: sources.get(slice.base?.path ?? '') ?? null,
    })),
    extraMetadata: new Map(), version: 2, preserveHoodieMetadata: false, missingSchedulePartitions: [],
  });
}

/** Chooses the slices with log files, those with the largest logs first. */
async function planCompaction({ snapshot, settings }: Planning, wanted: Iterable<string | object> | undefined, signal: AbortSignal | undefined): Promise<Uint8Array | undefined> {
  const { timeline, schema } = snapshot;
  const [compacting, clustering] = await Promise.all([pendingCompactions(timeline, signal), pendingClusterings(timeline, signal)]);
  const partitions = wanted && partitionFolders(settings, schema, wanted);
  const minFiles = settings.number('hoodie.compaction.logfile.num.threshold', 0);
  const minBytes = settings.number('hoodie.compaction.logfile.size.threshold', 0);
  const slices = (await snapshot.slices({ signal }))
    .filter(({ partition, fileId }) => !compacting.has(groupKey(partition, fileId)) && !clustering.has(groupKey(partition, fileId)) && partitions?.has(partition) !== false)
    .map((slice) => ({ ...slice, logs: slice.logs.filter(({ cdc }) => !cdc) }))
    .filter(({ logs }) => logs.length > 0 && logs.length >= minFiles)
    .map((slice) => ({ slice, metrics: sliceMetrics(slice) }))
    .filter(({ metrics }) => (metrics.get('TOTAL_LOG_FILES_SIZE') ?? 0) >= minBytes)
    .sort((left, right) => (right.metrics.get('TOTAL_LOG_FILES_SIZE') ?? 0) - (left.metrics.get('TOTAL_LOG_FILES_SIZE') ?? 0));
  let left = settings.number('hoodie.compaction.target.io', 512_000, 1);
  const chosen = slices.filter(({ metrics }) => {
    const fits = left > 0;
    left -= metrics.get('TOTAL_IO_MB') ?? 0;
    return fits;
  });
  return chosen.length > 0 ? compactionPlan(timeline, chosen.map(({ slice }) => slice), signal) : undefined;
}

/** @internal The files that a plan names, as they are in the table. */
export async function plannedSlice(snapshot: Snapshot, operation: CompactionOperation, signal: AbortSignal | undefined): Promise<FileSlice> {
  return filesOfPlan(await snapshot.fileGroups([operation.partition], signal), operation);
}

/** @internal The files that a plan names, among these file groups. */
export function filesOfPlan(groups: readonly FileGroup[], { partition, fileId, baseInstant, baseFile, logFiles }: CompactionOperation): FileSlice {
  const slices = groups.filter((group) => group.fileId === fileId && group.partition === partition).flatMap((group) => group.slices);
  const nameOf = (path: string): string => path.slice(path.lastIndexOf('/') + 1);
  const base = baseFile ? slices.find((slice) => slice.base?.name === nameOf(baseFile))?.base : undefined;
  const all = new Map(slices.flatMap(({ logs }) => logs).map((log) => [log.name, log]));
  const logs = logFiles.flatMap((path) => all.get(nameOf(path)) ?? []);
  if (baseFile && !base || logs.length < logFiles.length) {throw corrupt(`A file of the group ${fileId} that a plan is about is missing in the partition "${partition}"`);}
  return { partition, fileId, instant: baseInstant, ...(base && { base }), logs };
}

const parallelGroups = 4;

async function carryOut(context: WriteContext, transaction: Transaction, plan: unknown): Promise<{ files: WrittenFile[]; compacts: Map<string, ReadonlySet<string>> }> {
  const { settings, config, snapshot, definitions, signal } = transaction;
  const { schema } = snapshot;
  const operations = parseCompactionPlan(plan);
  const writer = new GroupWriter(transaction, new BaseFileFormat(settings, schema, statisticsFields(config, schema, definitions, settings)), context.merge);
  const compacts = new Map<string, ReadonlySet<string>>();
  let rowsProcessed = 0;
  const files = await mapParallel(operations, parallelGroups, async (operation) => {
    const slice = await plannedSlice(snapshot, operation, signal);
    const file = await writer.compact(slice);
    compacts.set(groupKey(slice.partition, slice.fileId), new Set([...slice.base ? [slice.base.name] : [], ...slice.logs.map(({ name }) => name)]));
    rowsProcessed += file.stat.numWrites;
    context.onProgress?.({ operation: 'compact', phase: 'writing', filesProcessed: compacts.size, filesTotal: operations.length, rowsProcessed });
    return file;
  });
  return { files, compacts };
}

/** @internal Merges log files into new base files. Plans that others left come first. */
export async function compact(context: WriteContext, { partitions, ...options }: CompactOptions = {}): Promise<void> {
  const wanted = partitions === undefined ? undefined : capturePartitions(partitions);
  const own = serviceContext(context, options);
  const { signal, onProgress } = own;
  const plan: PlanWork = {
    keepsPlan: true,
    async work(transaction, details) {
      const { files, compacts } = await carryOut(own, transaction, details);
      return { draft: { files, compacts }, completion: { action: 'commit', operation: 'COMPACT', compacted: true, check: async () => undefined } };
    },
  };
  onProgress?.({ operation: 'compact', phase: 'planning', filesProcessed: 0 });
  let earlier: readonly string[] = [];
  const begun = await schedule(own, 'compaction', async (planning) => {
    const { snapshot: { timeline } } = planning;
    earlier = pendingPlans(timeline, 'compaction').map((instant) => instant.time);
    return timeline.config.type === 'merge-on-read' ? planCompaction(planning, wanted, signal) : undefined;
  });
  if (begun) {await perform(own, begun, plan);}
  for (const time of earlier) {
    const other = await takeOver(own, 'compaction', time);
    if (other) {await perform(own, other, plan);}
  }
}
