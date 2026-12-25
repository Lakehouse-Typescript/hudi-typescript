import { columnsToIndex, columnStatsDefinition, indexedFields } from './column-stats.js';
import { requestedDetails } from './commit-metadata.js';
import { recordIndexDefinition, recordIndexKind, statsVersion } from './create-table.js';
import { corrupt, HudiError, invalid } from './errors.js';
import { expressionIndex, filterOptions } from './expression-index.js';
import { functionOptions } from './functions.js';
import type { FunctionName } from './functions.js';
import { IndexBuilder } from './index-build.js';
import { INDEX_DEFINITIONS_FILE, INDEX_DEFINITIONS_KEY, IndexDefinitions } from './index-definitions.js';
import type { IndexDefinition } from './index-definitions.js';
import { MetadataPartition, METADATA_FOLDER } from './metadata-table.js';
import { MetadataWriter } from './metadata-write.js';
import { isMissingFile } from './outdated.js';
import { secondaryIndex } from './secondary-index.js';
import { META_FIELDS } from './schema.js';
import type { HudiStruct } from './schema.js';
import { serviceContext } from './service.js';
import type { ServiceOptions } from './service.js';
import { Settings } from './settings.js';
import { Snapshot } from './snapshot.js';
import { removeFolder, requireWritable } from './storage.js';
import type { WritableStorage } from './storage.js';
import { subStorage } from './sub-storage.js';
import { changeTableConfig, METADATA_INFLIGHT_KEY, METADATA_PARTITIONS_KEY, readTableConfig } from './table-config.js';
import type { TableConfig } from './table-config.js';
import { isRecord } from './text.js';
import { TimelineWriter } from './timeline-write.js';
import { loadTimeline } from './timeline.js';
import type { Timeline } from './timeline.js';
import { enter, openForWrite } from './transaction.js';
import type { Opened } from './transaction.js';
import type { WriteContext } from './write-context.js';

/** An index that finds rows by their record key, which makes upserts and deletes fast. */
export interface RecordIndexOptions {
  readonly type: 'record';
  /** Whether a key is looked up in the whole `table`, which is the default, or in its `partition`. */
  readonly scope?: 'table' | 'partition';
}

/** An index that finds rows by the values of another column. */
export interface SecondaryIndexOptions<Column extends string = string> {
  readonly type: 'secondary';
  readonly column: Column;
  /** Defaults to the name of the column. */
  readonly name?: string;
}

/** An index with the lowest and highest value of columns in each file, which lets reads skip files. */
export interface ColumnStatsOptions<Column extends string = string> {
  readonly type: 'column-stats';
  /** Defaults to the first 32 columns. */
  readonly columns?: readonly Column[];
}

/** An index with the Bloom filters of the record keys in each file. */
export interface BloomIndexOptions {
  readonly type: 'bloom';
}

/** An index of what a function makes of a column, which lets reads with that function in their filter skip files. */
export interface ExpressionIndexOptions<Column extends string = string> {
  readonly type: 'expression';
  readonly column: Column;
  readonly function: FunctionName;
  /** What else the function needs, by the names that Spark has for it: `{ pos: 1, len: 3 }` for `substring`. */
  readonly options?: Readonly<Record<string, string | number>>;
  /** What is kept for each file: the lowest and highest result, or a Bloom filter of all results. Defaults to `column-stats`. */
  readonly using?: 'column-stats' | 'bloom';
  /** Defaults to the names of the function and the column. */
  readonly name?: string;
}

/** What {@link HudiTable.createIndex} makes. */
export type IndexOptions<Column extends string = string> =
  (RecordIndexOptions | SecondaryIndexOptions<Column> | ColumnStatsOptions<Column> | BloomIndexOptions | ExpressionIndexOptions<Column>) & ServiceOptions;

/** An index of a table. */
export interface HudiIndex {
  readonly name: string;
  readonly type: IndexOptions['type'];
  readonly columns: readonly string[];
  /** For a record index: whether it finds a key in the whole table or in its partition. */
  readonly scope?: 'table' | 'partition';
  /** For an expression index. */
  readonly function?: string;
  readonly options?: Readonly<Record<string, string>>;
  readonly using?: 'column-stats' | 'bloom';
}

const { files, columnStats, partitionStats, bloomFilters, recordIndex, secondaryIndex: secondaryPrefix, expressionIndex: expressionPrefix } = MetadataPartition;
const plainTypes: ReadonlyMap<string, IndexOptions['type']> = new Map([[recordIndex, 'record'], [columnStats, 'column-stats'], [bloomFilters, 'bloom']]);

/** The name that an index was given, without what Hudi puts in front. */
const givenName = (partition: string): string => partition.startsWith(secondaryPrefix) ? partition.slice(secondaryPrefix.length)
  : partition.startsWith(expressionPrefix) ? partition.slice(expressionPrefix.length) : partition;

function describe(partition: string, definition: IndexDefinition | undefined, keys: readonly string[]): HudiIndex | undefined {
  const name = givenName(partition);
  const columns = definition?.sourceFields ?? [];
  if (partition.startsWith(secondaryPrefix)) {return { name, type: 'secondary', columns };}
  if (partition.startsWith(expressionPrefix)) {
    const { expr: _, ...options } = definition?.options ?? {};
    return { name, type: 'expression', columns, function: definition?.function ?? '', options, using: definition?.type === bloomFilters ? 'bloom' : 'column-stats' };
  }
  const type = plainTypes.get(partition);
  return type && { name, type, columns: type === 'column-stats' ? columns.filter((column) => !META_FIELDS.includes(column)) : keys, ...(type === 'record' && { scope: definition?.options.isPartitioned === 'true' ? 'partition' : 'table' }) };
}

/** @internal The indexes that readers use. */
export async function listIndexes({ timeline: { storage, config } }: Snapshot, signal?: AbortSignal): Promise<HudiIndex[]> {
  const definitions = await IndexDefinitions.load(storage, config, signal);
  return config.metadataPartitions.flatMap((name) => describe(name, definitions.get(name), config.recordKeyFields) ?? []);
}

function indexName(prefix: string, name: string): string {
  if (!/^[A-Za-z_][A-Za-z0-9_]*$/u.test(name)) {throw invalid(`An index needs a name of letters, digits and _, not ${JSON.stringify(name)}`);}
  return prefix + name;
}

/** What an index is made from, and the partition of the metadata table it goes to. */
function definitionOf(options: IndexOptions, config: TableConfig, schema: HudiStruct, settings: Settings): IndexDefinition {
  const version = statsVersion(config) === 2 ? 'V2' : 'V1';
  switch (options.type) {
    case 'record': {
      if (config.recordKeyFields.length === 0) {throw invalid('A record index needs a table with a recordKey');}
      const { scope = recordIndexKind(settings) } = options;
      if (scope !== 'table' && scope !== 'partition') {throw invalid(`scope is table or partition, not ${JSON.stringify(scope)}`);}
      return recordIndexDefinition(scope === 'partition');
    }
    case 'bloom':
      if (!config.metaFields) {throw invalid('An index with Bloom filters needs a table with the meta columns');}
      return { name: bloomFilters, type: bloomFilters, function: bloomFilters, sourceFields: [], options: {}, version: 'V1' };
    case 'column-stats': {
      const names = options.columns ?? columnsToIndex(schema, false, statsVersion(config), settings.get);
      const fields = indexedFields(schema, names, statsVersion(config)).map(({ name }) => name);
      const missing = names.find((name) => !fields.includes(name));
      if (missing !== undefined) {throw invalid(`Statistics cannot be kept of the column ${JSON.stringify(missing)}`);}
      if (names.length === 0) {throw invalid('The table has no column that statistics can be kept of');}
      const meta = config.metaFields ? columnsToIndex(schema, true, statsVersion(config), settings.get).filter((name) => name.startsWith('_hoodie_')) : [];
      return columnStatsDefinition([...meta, ...names], statsVersion(config));
    }
    case 'secondary': {
      const { column, name = column?.replaceAll('.', '_') } = options;
      if (config.recordKeyFields.length === 0) {throw invalid('A secondary index needs a table with a recordKey');}
      const definition = { name: indexName(secondaryPrefix, name), type: 'secondary_index', function: 'identity', sourceFields: [column], options: {}, version };
      secondaryIndex(definition, schema.fields);
      return definition;
    }
    case 'expression': {
      const { column, function: fn, options: given = {}, using = 'column-stats', name = `${fn}_${column?.replaceAll('.', '_')}` } = options;
      if (using !== 'column-stats' && using !== 'bloom') {throw invalid(`using is column-stats or bloom, not ${JSON.stringify(using)}`);}
      const known = [...functionOptions[fn] ?? [], ...using === 'bloom' ? Object.keys(filterOptions) : []];
      const wrong = Object.keys(given).find((key) => !known.includes(key));
      if (functionOptions[fn] && wrong !== undefined) {throw invalid(`An index of ${fn} has no option ${wrong}${known.length > 0 ? `. It takes ${known.join(', ')}` : ''}`);}
      if (fn === 'identity' && using === 'column-stats') {throw invalid('The statistics of a column itself are in an index of the type column-stats');}
      const definition = {
        name: indexName(expressionPrefix, name), type: using === 'bloom' ? bloomFilters : columnStats, function: fn, sourceFields: [column],
        options: { expr: fn, ...Object.fromEntries(Object.entries(given).map(([key, value]) => [key, String(value)])) }, version,
      };
      expressionIndex(definition, schema.fields, settings);
      return definition;
    }
    default: throw invalid(`There is no index of the type ${JSON.stringify((options as { type?: unknown }).type)}`);
  }
}

/** What has to be built for an index: its own partition of the metadata table, and those it cannot do without. */
interface IndexPlan {
  readonly partitions: readonly string[];
  readonly definitions: IndexDefinitions;
}

function planIndex(definition: IndexDefinition, config: TableConfig, known: IndexDefinitions, settings: Settings): IndexPlan {
  const { name } = definition;
  const taken = config.writtenMetadataPartitions.find((partition) => givenName(partition) === givenName(name));
  if (taken !== undefined) {
    const isBuilt = config.metadataPartitions.includes(taken);
    throw new HudiError('INVALID_OPERATION', isBuilt ? `The table already has the index ${givenName(taken)}` : `Another writer is building the index ${givenName(taken)}. Drop it if that writer is gone`);
  }
  // Hudi does not write down what an index with Bloom filters is made from.
  let definitions = name === bloomFilters ? known : known.with(definition);
  const partitions = [name];
  const need = (partition: string, own?: IndexDefinition): void => {
    if (config.writtenMetadataPartitions.includes(partition)) {return;}
    partitions.unshift(partition);
    if (own) {definitions = definitions.with(own);}
  };
  if (name.startsWith(secondaryPrefix)) {
    if (known.get(recordIndex)?.options.isPartitioned === 'true' && config.writtenMetadataPartitions.includes(recordIndex)) {
      throw new HudiError('INVALID_OPERATION', 'A secondary index needs a record index with the scope table. The table has one with the scope partition');
    }
    need(recordIndex, recordIndexDefinition(false));
  }
  if (name === columnStats && config.partitionSpec.length > 0 && settings.flag('hoodie.metadata.index.partition.stats.enable', true)) {partitions.push(partitionStats);}
  need(files);
  return { partitions, definitions };
}

/** Commits that built parts of the metadata table. Their names cannot be used again. */
async function usedInstants(storage: WritableStorage, config: TableConfig, signal: AbortSignal | undefined): Promise<Set<string>> {
  const own = subStorage(storage, METADATA_FOLDER);
  const metadata = await readTableConfig(own, signal);
  if (!metadata) {throw corrupt(`The metadata table of ${config.name} has lost its settings`);}
  const timeline = await loadTimeline(own, metadata, signal);
  return new Set([...timeline.instants, ...await timeline.archived()].map(({ time }) => time));
}

/** Looks at the table again when cleaning took a file away before it was read. */
async function repeated<Result>(look: () => Promise<Result>): Promise<Result> {
  for (let looks = 1; ; looks++) {
    try {return await look();} catch (error) {
      if (!isMissingFile(error) || looks === 20) {throw error;}
    }
  }
}

/** @internal Builds an index from the rows that are there. Writers only have to wait for the end of it. */
export async function createIndex(context: WriteContext, options: IndexOptions): Promise<void> {
  if (typeof options !== 'object' || options === null) {throw invalid('createIndex needs to know the type of the index');}
  const own = serviceContext(context, options);
  const { given, signal, merge, onProgress } = own;
  const builder = new IndexBuilder(merge, signal, true);
  /** What the index needs of the table as it is. */
  const prepare = async (timeline: Timeline, settings: Settings): Promise<{ plan: IndexPlan; config: TableConfig; run: () => ReturnType<IndexBuilder['build']> }> => {
    const { config, storage } = timeline;
    const [now, known] = await Promise.all([Snapshot.at(timeline, { metadata: false, signal }), IndexDefinitions.load(storage, config, signal)]);
    const plan = planIndex(definitionOf(options, config, now.schema, settings), config, known, settings);
    const next = config.with(new Map([[METADATA_PARTITIONS_KEY, [...config.metadataPartitions, ...plan.partitions].sort().join(',')]]));
    return { plan, config: next, run: () => builder.build(plan.partitions, { now, settings: new Settings(next, given), definitions: plan.definitions }) };
  };
  onProgress?.({ operation: 'index', phase: 'reading', filesProcessed: 0 });
  // Most of the work is done before the table is locked. What this pass reads, the next one knows.
  await repeated(async () => {
    const early = await openForWrite(requireWritable(own.storage), given, signal);
    await (await prepare(early.timeline, early.settings)).run();
  });
  await enter(own, async ({ storage, timeline, settings }) => {
    const { plan: { partitions, definitions }, config: next, starts } = await repeated(async () => {
      const { run, ...rest } = await prepare(timeline, settings);
      return { ...rest, starts: await run() };
    });
    onProgress?.({ operation: 'index', phase: 'writing', filesProcessed: 0 });
    const writer = new MetadataWriter(storage, timeline.config);
    if (partitions.includes(files)) {
      await removeFolder(storage, METADATA_FOLDER);
      await writer.create(starts);
    } else {
      // Something may be left of an index with the same name.
      for (const partition of partitions) {await removeFolder(storage, `${METADATA_FOLDER}/${partition}`);}
      await writer.start(starts, await usedInstants(storage, timeline.config, signal));
    }
    const path = new Map(timeline.config.get(INDEX_DEFINITIONS_KEY) === undefined ? [[INDEX_DEFINITIONS_KEY, INDEX_DEFINITIONS_FILE]] : []);
    await definitions.save(storage, timeline.config.with(path));
    signal?.throwIfAborted();
    await changeTableConfig(storage, timeline.config, new Map([...path, [METADATA_PARTITIONS_KEY, next.metadataPartitions.join(',')]]));
  });
}

/** Takes instants off the timeline that build one of the partitions. */
async function removePlans(storage: WritableStorage, timeline: Timeline, partitions: readonly string[], signal: AbortSignal | undefined): Promise<void> {
  for (const instant of timeline.of('indexing').filter(({ state }) => state !== 'completed')) {
    const plan = await requestedDetails(timeline, instant, signal).catch(() => undefined);
    const infos: unknown[] = isRecord(plan) && Array.isArray(plan.indexPartitionInfos) ? plan.indexPartitionInfos : [];
    const isOwn = infos.some((info) => isRecord(info) && partitions.includes(String(info.metadataPartitionPath)));
    if (isOwn) {await new TimelineWriter(storage, timeline.config).remove(instant.time, 'indexing');}
  }
}

function partitionOf(config: TableConfig, name: string): string {
  const all = config.writtenMetadataPartitions.filter((partition) => partition !== files && partition !== partitionStats);
  if (all.includes(name)) {return name;}
  const [first, ...others] = all.filter((partition) => givenName(partition) === name || plainTypes.get(partition) === name);
  if (others.length > 0) {throw invalid(`The table has several indexes with the name ${name}: ${[first, ...others].join(', ')}`);}
  if (first === undefined) {throw new HudiError('INVALID_OPERATION', `The table has no index ${JSON.stringify(name)}`);}
  return first;
}

/** @internal */
export async function dropIndex(context: WriteContext, name: string, options: ServiceOptions = {}): Promise<void> {
  const own = serviceContext(context, options);
  await enter(own, async ({ storage, timeline }: Opened) => {
    const { config } = timeline;
    const partition = partitionOf(config, name);
    const dependents = partition === recordIndex ? config.writtenMetadataPartitions.filter((one) => one.startsWith(secondaryPrefix)) : [];
    if (dependents.length > 0) {throw new HudiError('INVALID_OPERATION', `Secondary indexes need the record index. Drop ${dependents.map(givenName).join(', ')} first`);}
    const gone = partition === columnStats ? [partition, partitionStats] : [partition];
    await dropPartitions(storage, timeline, gone, own.signal);
  });
}

/** Readers and writers forget the indexes before their files are gone. */
async function dropPartitions(storage: WritableStorage, timeline: Timeline, gone: readonly string[], signal: AbortSignal | undefined): Promise<void> {
  const { config } = timeline;
  const without = (names: readonly string[]): string => names.filter((name) => !gone.includes(name)).join(',');
  await removePlans(storage, timeline, gone, signal);
  const next = await changeTableConfig(storage, config, new Map([
    [METADATA_PARTITIONS_KEY, without(config.metadataPartitions)], [METADATA_INFLIGHT_KEY, without(config.inflightMetadataPartitions)],
  ]));
  let definitions = await IndexDefinitions.load(storage, next, signal);
  for (const name of gone) {definitions = definitions.without(name);}
  await definitions.save(storage, next);
  for (const name of gone) {await removeFolder(storage, `${METADATA_FOLDER}/${name}`);}
}
