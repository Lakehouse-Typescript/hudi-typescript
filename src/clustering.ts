import { BaseFileFormat } from './base-file-write.js';
import { sourceUris } from './bootstrap.js';
import { BucketIndex } from './bucket-index.js';
import { statsRange } from './column-range.js';
import type { CompactionOperation } from './commit-metadata.js';
import { plannedSlice, sliceMetrics } from './compaction.js';
import { pendingClusterings } from './conflicts.js';
import { GroupWriter, MovedRows } from './data-writer.js';
import type { StoredBatch } from './data-writer.js';
import type { AddedKeys, Draft, WrittenFile } from './draft.js';
import { HudiCommitConflictError, HudiError, invalid } from './errors.js';
import { groupKey, pendingCompactions } from './file-view.js';
import type { FileSlice } from './file-view.js';
import { fileUri } from './file-uri.js';
import { statisticsFields } from './index-update.js';
import { MetadataPartition } from './metadata-table.js';
import { comparator } from './ordering.js';
import { mapParallel } from './parallel.js';
import type { ColumnVector } from './parquet-read.js';
import { partitionFolders } from './partition-names.js';
import { sortRows } from './row-order.js';
import type { RowLayout } from './row-order.js';
import type { Row } from './schema-builder.js';
import { fieldOf } from './schema.js';
import { pendingPlans, perform, schedule, serviceContext, takeOver } from './service.js';
import type { Planning, PlanWork, ServiceOptions } from './service.js';
import type { Settings } from './settings.js';
import type { Snapshot } from './snapshot.js';
import { entriesOf, isRecord } from './text.js';
import { encodeInstantFile } from './timeline-write.js';
import type { Transaction } from './transaction.js';
import { gather } from './write-batch.js';
import type { WriteContext } from './write-context.js';
import { capturePartitions } from './write-inputs.js';

export interface ClusterOptions<WriteRow extends object = Row> extends ServiceOptions {
  /**
   * Columns to sort the rows by. Filters on them then skip more files. Without columns, small files are joined into bigger ones and
   * the rows keep their order.
   */
  readonly by?: string | readonly string[];
  /** How the rows of files are sorted. Defaults to `linear`. */
  readonly layout?: RowLayout;
  /** Only these partitions, given as folder names or as objects with the partition columns. */
  readonly partitions?: Iterable<string | Partial<WriteRow>>;
  /** About how many bytes a new file gets. Defaults to 120 MB. */
  readonly targetFileSize?: number;
  /** Files of this size and more stay as they are. Defaults to three quarters of the target, or to every file when rows are sorted. */
  readonly smallFileLimit?: number;
}

const setting = {
  sortColumns: 'hoodie.clustering.plan.strategy.sort.columns', layout: 'hoodie.layout.optimize.strategy',
  target: 'hoodie.clustering.plan.strategy.target.file.max.bytes', small: 'hoodie.clustering.plan.strategy.small.file.limit',
  group: 'hoodie.clustering.plan.strategy.max.bytes.per.group', groups: 'hoodie.clustering.plan.strategy.max.num.groups',
} as const;

const layouts: Readonly<Record<string, RowLayout>> = { linear: 'linear', 'z-order': 'z-order', hilbert: 'hilbert' };

/** The options as settings, which go into the plan. */
function clusterSettings({ by, layout, targetFileSize, smallFileLimit }: ClusterOptions): Record<string, string | number> {
  const columns = by === undefined ? undefined : typeof by === 'string' ? [by] : by;
  if (columns?.length === 0) {throw invalid('by has to name a column');}
  return {
    ...(columns && { [setting.sortColumns]: columns.join(','), ...(smallFileLimit === undefined && { [setting.small]: Number.MAX_SAFE_INTEGER }) }),
    ...(layout !== undefined && { [setting.layout]: layout }), ...(targetFileSize !== undefined && { [setting.target]: targetFileSize }),
    ...(smallFileLimit !== undefined && { [setting.small]: smallFileLimit }),
  };
}

const columnList = (text: string | undefined): string[] => (text ?? '').split(',').map((name) => name.trim()).filter((name) => name !== '');

function layoutOf(text = 'linear'): RowLayout {
  const layout = layouts[text.toLowerCase()];
  if (!layout) {throw invalid(`${text} is no layout of rows. Choose linear, z-order or hilbert`);}
  return layout;
}

const sizeOf = ({ base, logs }: FileSlice): number => logs.reduce((sum, { size }) => sum + size, base?.size ?? 0);

/** Slices by the lowest value of a column, so that those that go together are next to each other. */
async function inOrder(snapshot: Snapshot, slices: readonly FileSlice[], column: string | undefined): Promise<readonly FileSlice[]> {
  const field = column === undefined ? undefined : fieldOf(snapshot.schema, column);
  if (!field || !snapshot.metadata?.has(MetadataPartition.columnStats)) {return slices;}
  const files = slices.flatMap(({ base }) => base ?? []);
  const stats = await snapshot.statistics(snapshot.metadata, files, [field.name]);
  const compare = comparator(field.type);
  const known: { readonly slice: FileSlice; readonly least: unknown }[] = [];
  const others: FileSlice[] = [];
  for (const slice of slices) {
    const own = slice.base && stats.get(`${slice.partition}/${slice.base.name}`)?.get(field.name);
    const least = own && statsRange(own, field.type)?.min;
    if (least === undefined) {others.push(slice);} else {known.push({ slice, least });}
  }
  return [...known.sort((left, right) => compare(left.least, right.least)).map(({ slice }) => slice), ...others];
}

async function planClustering({ snapshot, settings }: Planning, wanted: Iterable<string | object> | undefined, signal: AbortSignal | undefined): Promise<Uint8Array | undefined> {
  const { timeline, schema } = snapshot;
  const target = targetSize(settings);
  const small = settings.number(setting.small, Math.floor(target * 0.75));
  const perGroup = settings.number(setting.group, 2 * target, 1);
  const most = settings.number(setting.groups, Infinity, 1);
  const columns = columnList(settings.get(setting.sortColumns));
  layoutOf(settings.get(setting.layout));
  // Fails on columns that cannot be sorted by before there is a plan.
  sortRows(schema.fields.map(() => []), schema.fields, columns, 'linear', 0);
  const [compacting, clustering] = await Promise.all([pendingCompactions(timeline, signal), pendingClusterings(timeline, signal)]);
  const partitions = wanted && partitionFolders(settings, schema, wanted);
  const byPartition = new Map<string, FileSlice[]>();
  for (const slice of await snapshot.slices({ signal })) {
    const { partition, fileId } = slice;
    const key = groupKey(partition, fileId);
    if (compacting.has(key) || clustering.has(key) || partitions?.has(partition) === false || sizeOf(slice) >= small) {continue;}
    const own = byPartition.get(partition);
    const plain = { ...slice, logs: slice.logs.filter(({ cdc }) => !cdc) };
    if (own) {own.push(plain);} else {byPartition.set(partition, [plain]);}
  }
  const groups: FileSlice[][] = [];
  for (const slices of byPartition.values()) {
    let open: FileSlice[] = [];
    let bytes = 0;
    for (const slice of await inOrder(snapshot, slices, columns[0])) {
      if (open.length > 0 && bytes + sizeOf(slice) > perGroup) {groups.push(open); open = []; bytes = 0;}
      open.push(slice);
      bytes += sizeOf(slice);
    }
    if (open.length > 0) {groups.push(open);}
  }
  // One file alone gains nothing from being written again in the same order.
  const chosen = groups.filter((slices) => columns.length > 0 || slices.length > 1 || (slices[0]?.logs.length ?? 0) > 0).slice(0, most);
  if (chosen.length === 0) {return undefined;}
  const sources = await sourceUris(snapshot.timeline, chosen.flat(), signal);
  const params = new Map([[setting.target, String(target)], ...(columns.length > 0 ? [[setting.sortColumns, columns.join(',')], [setting.layout, layoutOf(settings.get(setting.layout))]] as const : [])]);
  return encodeInstantFile('requestedReplace', {
    operationType: 'CLUSTER', extraMetadata: new Map(), version: 1,
    clusteringPlan: {
      inputGroups: chosen.map((slices) => ({
        slices: slices.map(({ partition, fileId, base, logs }) => ({
          dataFilePath: base ? fileUri(snapshot.storage, base.path) : '', deltaFilePaths: logs.map(({ path }) => fileUri(snapshot.storage, path)), fileId,
          partitionPath: partition, bootstrapFilePath: sources.get(base?.path ?? '') ?? '', version: 1,
        })),
        metrics: slices.map(sliceMetrics).reduce((sum, metrics) => new Map(Array.from(sum, ([key, value]) => [key, value + (metrics.get(key) ?? 0)]))),
        numOutputFileGroups: Math.max(1, Math.ceil(slices.reduce((sum, slice) => sum + sizeOf(slice), 0) / target)), extraMetadata: new Map(), version: 1,
      })),
      strategy: { strategyClassName: 'org.apache.hudi.client.clustering.run.strategy.SparkSortAndSizeExecutionStrategy', strategyParams: params, version: 1 },
      extraMetadata: new Map(), version: 1, preserveHoodieMetadata: true, missingSchedulePartitions: [],
    },
  });
}

const targetSize = (settings: Settings): number => settings.number(setting.target, settings.number('hoodie.parquet.max.file.size', 125_829_120, 1), 1);

/** The parts of a plan that carrying it out needs. */
function parsePlan(value: unknown): { groups: CompactionOperation[][]; params: ReadonlyMap<string, string> } {
  const plan = isRecord(value) && isRecord(value.clusteringPlan) ? value.clusteringPlan : {};
  const text = (item: unknown): string => typeof item === 'string' ? item : '';
  const groups = (Array.isArray(plan.inputGroups) ? plan.inputGroups : []).filter(isRecord).map(({ slices }) => (Array.isArray(slices) ? slices : []).filter(isRecord)
    .map((slice): CompactionOperation => ({
      baseInstant: '', partition: text(slice.partitionPath), fileId: text(slice.fileId), baseFile: text(slice.dataFilePath) || undefined,
      logFiles: Array.isArray(slice.deltaFilePaths) ? slice.deltaFilePaths.map(String) : [],
    })));
  const params = isRecord(plan.strategy) ? entriesOf(plan.strategy.strategyParams) : [];
  return { groups, params: new Map(params.map(([key, setting]) => [key, String(setting)])) };
}

const parallelGroups = 2;

async function carryOut(context: WriteContext, transaction: Transaction, plan: unknown): Promise<Draft> {
  const { config, snapshot, definitions, signal } = transaction;
  const { schema } = snapshot;
  const { groups, params } = parsePlan(plan);
  const settings = transaction.settings.with(params);
  const columns = columnList(params.get(setting.sortColumns));
  const layout = layoutOf(params.get(setting.layout));
  const format = new BaseFileFormat(settings.with(new Map([['hoodie.parquet.max.file.size', String(targetSize(settings))]])), schema, statisticsFields(config, schema, definitions, settings));
  const reader = new GroupWriter(transaction, format, context.merge);
  const keepsKeys = config.writtenMetadataPartitions.includes(MetadataPartition.recordIndex);
  const files: WrittenFile[] = [];
  const added: AddedKeys[] = [];
  const replaced = new Map<string, string[]>();
  let done = 0;
  let rowsProcessed = 0;
  await mapParallel(groups, parallelGroups, async (group) => {
    const slices = await mapParallel(group, 8, (slice) => plannedSlice(snapshot, slice, signal));
    const [first] = slices;
    if (!first) {return;}
    const moved = new MovedRows(transaction, format, reader, first.partition, keepsKeys);
    if (columns.length === 0) {
      for (const slice of slices) {for await (const batch of reader.read(slice)) {await moved.add(batch);}}
    } else {await sortInto(moved, reader, slices, columns, layout);}
    await moved.finish();
    files.push(...moved.files);
    added.push(...moved.added);
    replaced.set(first.partition, [...replaced.get(first.partition) ?? [], ...slices.map(({ fileId }) => fileId)]);
    done++;
    rowsProcessed += moved.files.reduce((sum, { stat }) => sum + stat.numWrites, 0);
    context.onProgress?.({ operation: 'cluster', phase: 'writing', filesProcessed: done, filesTotal: groups.length, rowsProcessed });
  });
  return { files, added, replaced };
}

const sortedChunk = 1 << 14;

async function sortInto(moved: MovedRows, reader: GroupWriter, slices: readonly FileSlice[], by: readonly string[], layout: RowLayout): Promise<void> {
  const columns: unknown[][] = reader.stored.map(() => []);
  const keys: unknown[] = [];
  const take = (into: unknown[], from: ColumnVector, rows: number): void => {for (let row = 0; row < rows; row++) {into.push(from[row]);}};
  for (const slice of slices) {
    for await (const batch of reader.read(slice)) {
      for (const [slot, column] of columns.entries()) {take(column, batch.columns[slot] as ColumnVector, batch.rows);}
      take(keys, batch.keys, batch.rows);
    }
  }
  const order = sortRows(columns, reader.stored, by, layout, keys.length);
  for (let start = 0; start < order.length; start += sortedChunk) {
    const rows = order.slice(start, start + sortedChunk);
    const batch: StoredBatch = { rows: rows.length, columns: columns.map((column) => gather(column, rows)), keys: gather(keys, rows) };
    await moved.add(batch);
  }
}

/** Fails if a file group of the plan was changed, which writers that keep to the plan do not do. */
async function checkUnchanged(now: Snapshot, plan: unknown, time: string, signal: AbortSignal | undefined): Promise<void> {
  const names = new Map(parsePlan(plan).groups.flat().map(({ partition, fileId, baseFile, logFiles }) => [groupKey(partition, fileId), {
    partition, fileId, files: [...baseFile ? [baseFile] : [], ...logFiles].map((path) => path.slice(path.lastIndexOf('/') + 1)).sort(),
  }]));
  const groups = new Map<string, Set<string>>();
  for (const { partition, fileId } of names.values()) {groups.set(partition, (groups.get(partition) ?? new Set()).add(fileId));}
  const present = new Map((await now.slices({ groups, signal })).map(({ partition, fileId, base, logs }) =>
    [groupKey(partition, fileId), [...base ? [base.name] : [], ...logs.filter(({ cdc }) => !cdc).map(({ name }) => name)].sort()]));
  for (const [key, { files, partition }] of names) {
    if (String(present.get(key)) !== String(files)) {
      throw new HudiCommitConflictError(`File groups of the partition "${partition}" were changed while the clustering ${time} was going on. Nothing of it is visible`);
    }
  }
}

/** @internal Writes the rows of file groups into new ones, which are bigger or sorted. Plans that others left come first. */
export async function cluster(context: WriteContext, { partitions, ...options }: ClusterOptions = {}): Promise<void> {
  const wanted = partitions === undefined ? undefined : capturePartitions(partitions);
  const own = serviceContext(context, { ...clusterSettings(options), ...options });
  const { signal, onProgress } = own;
  const plan = (time: string): PlanWork => ({
    keepsPlan: false,
    work: async (transaction, details) => ({
      draft: await carryOut(own, transaction, details),
      completion: { action: 'replacecommit', operation: 'CLUSTER', check: (now) => checkUnchanged(now, details, time, signal) },
    }),
  });
  onProgress?.({ operation: 'cluster', phase: 'planning', filesProcessed: 0 });
  let earlier: readonly string[] = [];
  const begun = await schedule(own, 'clustering', async (planning) => {
    const { snapshot, settings } = planning;
    if ((settings.get('hoodie.index.type') ?? '').toUpperCase() === 'BUCKET' || BucketIndex.made(await snapshot.slices({ signal }))) {
      throw new HudiError('INVALID_OPERATION', 'The files of a table with a bucket index cannot be clustered, because each one stands for a bucket');
    }
    earlier = pendingPlans(snapshot.timeline, 'clustering').map((instant) => instant.time);
    return planClustering(planning, wanted, signal);
  });
  if (begun) {await perform(own, begun, plan(begun.instant));}
  for (const time of earlier) {
    const other = await takeOver(own, 'clustering', time);
    if (other) {await perform(own, other, plan(time));}
  }
}
