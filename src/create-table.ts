import { columnsToIndex, columnStatsDefinition } from './column-stats.js';
import type { StatsVersion } from './column-stats.js';
import { HudiError, invalid, UnsupportedHudiFeatureError } from './errors.js';
import { INDEX_DEFINITIONS_FILE, INDEX_DEFINITIONS_KEY, IndexDefinitions } from './index-definitions.js';
import type { IndexDefinition } from './index-definitions.js';
import { inferKeyGenerator, keyGenerator } from './key-generator.js';
import { acquireLock } from './locks.js';
import type { HudiLockProvider } from './locks.js';
import { METADATA_FOLDER, MetadataPartition } from './metadata-table.js';
import { fileListRecords, MetadataWriter } from './metadata-write.js';
import type { IndexStart } from './metadata-write.js';
import { formatProperties } from './properties.js';
import type { RowMerge } from './scan.js';
import { checkSchema } from './schema-builder.js';
import type { HudiRow, Row } from './schema-builder.js';
import { isMetaField, nestedField, printAvroSchema } from './schema.js';
import type { HudiStruct } from './schema.js';
import { Settings, takeSettings } from './settings.js';
import type { HudiSettings } from './settings.js';
import { removeFolder, requireWritable } from './storage.js';
import type { HudiStorage, WritableStorage } from './storage.js';
import { COMMIT_TIME_STRATEGY, EVENT_TIME_STRATEGY, PROPERTIES_FILE, readTableConfig, TableConfig, tableChecksum } from './table-config.js';
import type { HudiTableType } from './table-config.js';

/** What a new table looks like. Any setting of Hudi goes in by its own name, such as `hoodie.parquet.max.file.size`. */
export interface CreateTableOptions<Schema extends HudiStruct = HudiStruct> extends HudiSettings {
  /** `copy-on-write`, the default, rewrites files on updates. `merge-on-read` writes updates to log files, which reads merge. */
  readonly type?: HudiTableType;
  /** Defaults to the last part of the location. */
  readonly name?: string;
  /** The columns that identify a row. Rows of a table without them can only be appended. */
  readonly recordKey?: string | readonly string[];
  /** The columns that decide about a row's folder. */
  readonly partitionBy?: string | readonly string[];
  /** Of two rows with the same key, the one with the higher values in these columns wins. By default the later write wins. */
  readonly orderingFields?: string | readonly string[];
  /** Version of the table format: 9, the default, for Hudi 1.1 and later, or 8 for Hudi 1.0. */
  readonly tableVersion?: 8 | 9;
  /** Merges rows with the same key, in place of `orderingFields`. Every reader of the table needs the same function. */
  readonly merge?: RowMerge<HudiRow<Schema> & Row>;
  /** Keeps the rows before and after each change, for fast `changes()`. */
  readonly changeDataCapture?: boolean;
  /** Keeps an index from each key to its file, for fast updates and lookups in big tables. */
  readonly recordIndex?: boolean;
  /**
   * Says that no two rows have the same key. Filters on key columns, and on columns with a secondary index, then go through the indexes,
   * which know one row of each key. It holds for tables that only get rows by `upsert`, or by `append` with `duplicates` set.
   */
  readonly uniqueKeys?: boolean;
  /** Names folders `city=paris` rather than `paris`. */
  readonly hiveStylePartitioning?: boolean;
  /** Keeps writers apart in a way of your own. By default a lock file in the table does. */
  readonly lock?: HudiLockProvider;
  readonly signal?: AbortSignal;
}

function names(value: string | readonly string[] | undefined): string[] {
  return value === undefined ? [] : typeof value === 'string' ? [value] : [...value];
}

/** Settings that belong to the table rather than to one writer. The index type decides about the names of its files. */
const persisted = /^hoodie\.(?:table\.(?!services\.)|database\.name$|timeline\.path$|populate\.meta\.fields$|record\.merge\.|compaction\.payload\.class$|index\.type$|index\.bucket\.|bucket\.index\.|keygen\.timebased\.|datasource\.write\.(?:hive_style_partitioning|partitionpath\.urlencode|drop\.partition\.columns|slash\.separated\.date\.partitioning)$)/u;
const generatorTypes = {
  simple: 'SIMPLE', complex: 'COMPLEX', 'non-partitioned': 'NON_PARTITION', timestamp: 'TIMESTAMP', custom: 'CUSTOM', 'user-provided': '',
} as const;
const customStrategy = '00000000-0000-0000-0000-000000000000';

function mergeProperties(version: number, ordering: readonly string[], custom: boolean, given: ReadonlyMap<string, string>): [string, string][] {
  if ([...given.keys()].some((key) => key.startsWith('hoodie.record.merge.') || key === 'hoodie.compaction.payload.class')) {return [];}
  if (custom) {return [['hoodie.record.merge.mode', 'CUSTOM'], ['hoodie.record.merge.strategy.id', customStrategy]];}
  const eventTime = ordering.length > 0;
  const mode: [string, string] = ['hoodie.record.merge.mode', eventTime ? 'EVENT_TIME_ORDERING' : 'COMMIT_TIME_ORDERING'];
  if (version >= 9) {return [mode];}
  const payload = eventTime ? 'DefaultHoodieRecordPayload' : 'OverwriteWithLatestAvroPayload';
  return [
    mode, ['hoodie.compaction.payload.class', `org.apache.hudi.common.model.${payload}`],
    ['hoodie.record.merge.strategy.id', eventTime ? EVENT_TIME_STRATEGY : COMMIT_TIME_STRATEGY],
  ];
}

/** @internal The form that statistics of a table have. */
export function statsVersion({ version }: TableConfig, definitions?: IndexDefinitions): StatsVersion {
  // A table keeps the version of its statistics when Hudi upgrades it.
  const own = definitions && (definitions.get(MetadataPartition.columnStats) ?? definitions.get(MetadataPartition.partitionStats))?.version;
  return own === undefined ? version >= 9 ? 2 : 1 : own === 'V1' ? 1 : 2;
}

/** The partitions of the metadata table that a new table starts with. */
function metadataPartitions(options: CreateTableOptions, given: ReadonlyMap<string, string>, partitioned: boolean): string[] {
  const flag = (keys: readonly string[], fallback: boolean): boolean => {
    const value = keys.map((key) => given.get(key)).find((text) => text !== undefined);
    return value === undefined ? fallback : value.toLowerCase() === 'true';
  };
  const recordIndex = options.recordIndex ?? flag([
    'hoodie.metadata.global.record.level.index.enable', 'hoodie.metadata.record.index.enable', 'hoodie.metadata.record.level.index.enable',
  ], false);
  if (!flag(['hoodie.metadata.enable'], true)) {
    if (recordIndex) {throw invalid('A record index needs the metadata table, which hoodie.metadata.enable=false turns off');}
    return [];
  }
  const stats = flag(['hoodie.metadata.index.column.stats.enable'], true);
  return [
    MetadataPartition.files, ...(stats ? [MetadataPartition.columnStats] : []),
    ...(recordIndex ? [MetadataPartition.recordIndex] : []),
    ...(flag(['hoodie.metadata.index.bloom.filter.enable'], false) ? [MetadataPartition.bloomFilters] : []),
    ...(stats && partitioned && flag(['hoodie.metadata.index.partition.stats.enable'], true) ? [MetadataPartition.partitionStats] : []),
  ];
}

/** @internal Whether a record index finds a key in the whole table or within a partition. */
export function recordIndexKind(settings: Settings): 'table' | 'partition' {
  const whole = settings.flag('hoodie.metadata.global.record.level.index.enable', settings.flag('hoodie.metadata.record.index.enable', false));
  return settings.flag('hoodie.metadata.record.level.index.enable', false) && !whole ? 'partition' : 'table';
}

/** @internal */
export function recordIndexDefinition(byPartition: boolean): IndexDefinition {
  const name = MetadataPartition.recordIndex;
  return { name, type: name, function: '', sourceFields: [], options: { isPartitioned: String(byPartition) }, version: 'V1' };
}

/** @internal The empty file groups that an index starts with. */
export function emptyIndex(partition: string, settings: Settings): IndexStart {
  const groups = {
    [MetadataPartition.columnStats]: settings.number('hoodie.metadata.index.column.stats.file.group.count', 2, 1),
    [MetadataPartition.bloomFilters]: settings.number('hoodie.metadata.index.bloom.filter.file.group.count', 4, 1),
    [MetadataPartition.recordIndex]: settings.number('hoodie.metadata.global.record.level.index.min.filegroup.count',
      settings.number('hoodie.metadata.record.index.min.filegroup.count', 10, 1), 1),
  }[partition] ?? 1;
  return { partition, groups, records: partition === MetadataPartition.files ? fileListRecords(new Map()) : new Map() };
}

/** @internal The name in the Avro schemas of a table. */
export function schemaName(config: TableConfig): string {
  const name = config.name.replace(/[^A-Za-z0-9_]/gu, '_').replace(/^(?=\d)/u, '_');
  return `hoodie.${name}.${name}_record`;
}

const avroName = /^[A-Za-z_][A-Za-z0-9_]*$/u;

function checkColumns(schema: HudiStruct, keys: readonly string[], partition: readonly { readonly name: string }[], ordering: readonly string[]): void {
  checkSchema(schema);
  if (schema.fields.length === 0) {throw invalid('A table needs at least one column');}
  for (const { name } of schema.fields) {
    if (isMetaField(name)) {throw invalid(`Column ${name} has a name that Hudi uses itself`);}
    if (!avroName.test(name)) {throw invalid(`Column ${JSON.stringify(name)} needs a name of letters, digits and _`);}
  }
  for (const [what, list] of [['recordKey', keys], ['partitionBy', partition.map(({ name }) => name)], ['orderingFields', ordering]] as const) {
    if (new Set(list).size !== list.length) {throw invalid(`${what} names a column twice`);}
    for (const name of list) {
      if (!nestedField(schema, name)) {throw invalid(`${what} names the column ${JSON.stringify(name)}, which the schema does not have`);}
    }
  }
}

/** @internal The settings of a new table. */
export function newTableConfig(location: string, schema: HudiStruct, options: CreateTableOptions): TableConfig {
  const given = takeSettings(options);
  const version = options.tableVersion ?? Number(given.get('hoodie.write.table.version') ?? 9);
  if (version !== 8 && version !== 9) {throw invalid(`Tables are created in version 8 or 9, not ${version}`);}
  const name = options.name ?? given.get('hoodie.table.name') ?? decodeURIComponent(/([^/\\]+)[/\\]*$/u.exec(location)?.[1] ?? 'table');
  if (!/^[^\s/\\]+$/u.test(name)) {throw invalid(`${JSON.stringify(name)} is no name for a table. Set the name option`);}
  const type = options.type ?? (given.get('hoodie.datasource.write.table.type') === 'MERGE_ON_READ' ? 'merge-on-read' : 'copy-on-write');
  if (type !== 'copy-on-write' && type !== 'merge-on-read') {throw invalid(`type is copy-on-write or merge-on-read, not ${JSON.stringify(type)}`);}
  const listed = (own: string | readonly string[] | undefined, ...keys: string[]): string[] => own !== undefined ? names(own)
    : (keys.map((key) => given.get(key)).find((text) => text !== undefined) ?? '').split(',').map((item) => item.trim()).filter((item) => item !== '');
  const keys = listed(options.recordKey, 'hoodie.table.recordkey.fields', 'hoodie.datasource.write.recordkey.field');
  const partition = listed(options.partitionBy, 'hoodie.table.partition.fields', 'hoodie.datasource.write.partitionpath.field');
  const ordering = listed(options.orderingFields, 'hoodie.table.ordering.fields', 'hoodie.datasource.write.precombine.field');
  const spec = new TableConfig(new Map([['hoodie.table.partition.fields', partition.join(',')]])).partitionSpec;
  checkColumns(schema, keys, spec, ordering);
  if (options.merge && ordering.length > 0) {throw invalid('A table merges rows either with a merge function or by orderingFields');}
  if (keys.length === 0 && (ordering.length > 0 || options.recordIndex)) {throw invalid('orderingFields and recordIndex need a recordKey');}
  const kind = inferKeyGenerator(keys.length, spec);
  const own = new Map([...given].filter(([key]) => persisted.test(key)));
  const partitions = metadataPartitions(options, given, spec.length > 0);
  const generator: [string, string][] = own.has('hoodie.table.keygenerator.type') || own.has('hoodie.table.keygenerator.class') ? []
    : [['hoodie.table.keygenerator.type', generatorTypes[kind]]];
  const properties = new Map<string, string>([
    ['hoodie.archivelog.folder', 'history'], ['hoodie.datasource.write.drop.partition.columns', 'false'],
    ['hoodie.datasource.write.hive_style_partitioning', String(options.hiveStylePartitioning ?? false)],
    ['hoodie.datasource.write.partitionpath.urlencode', 'false'], ['hoodie.partition.metafile.use.base.format', 'false'],
    ['hoodie.populate.meta.fields', 'true'], ...mergeProperties(version, ordering, options.merge !== undefined, given),
    ['hoodie.table.base.file.format', 'PARQUET'], ['hoodie.table.cdc.enabled', String(options.changeDataCapture ?? false)],
    ['hoodie.table.cdc.supplemental.logging.mode', 'DATA_BEFORE_AFTER'], ['hoodie.table.format', 'native'], ...generator,
    ['hoodie.table.metadata.partitions.inflight', ''], ['hoodie.table.multiple.base.file.formats.enable', 'false'],
    ['hoodie.table.timeline.timezone', 'UTC'], ['hoodie.timeline.history.path', 'history'], ['hoodie.timeline.path', 'timeline'],
    ...(partitions.length > 0 ? [[INDEX_DEFINITIONS_KEY, INDEX_DEFINITIONS_FILE] as [string, string]] : []),
    ...own,
    ['hoodie.table.name', name], ['hoodie.table.type', type === 'merge-on-read' ? 'MERGE_ON_READ' : 'COPY_ON_WRITE'],
    ['hoodie.table.version', String(version)], ['hoodie.table.initial.version', String(version)], ['hoodie.timeline.layout.version', '2'],
    ['hoodie.table.metadata.partitions', partitions.sort().join(',')],
    ...(keys.length > 0 ? [['hoodie.table.recordkey.fields', keys.join(',')] as [string, string]] : []),
    ...(partition.length > 0 ? [['hoodie.table.partition.fields', partition.join(',')] as [string, string]] : []),
    ...(ordering.length > 0 ? [['hoodie.table.ordering.fields', ordering.join(',')] as [string, string]] : []),
    ...(ordering.length > 0 && version < 9 ? [['hoodie.table.precombine.field', ordering.join(',')] as [string, string]] : []),
  ]);
  properties.set('hoodie.table.checksum', tableChecksum(properties));
  properties.set('hoodie.table.create.schema', printAvroSchema(schema, schemaName(new TableConfig(properties))));
  const config = new TableConfig(properties);
  if (config.get('hoodie.table.base.file.format')?.toUpperCase() !== 'PARQUET') {
    throw new UnsupportedHudiFeatureError('Tables are written with Parquet base files');
  }
  if (config.cdc && !config.metaFields) {throw invalid('changeDataCapture needs the meta columns');}
  // Finds columns of types that cannot be in a key or a folder name.
  keyGenerator(config, schema.fields, new Settings(config, given).get);
  return config;
}

/** The first partitions of the metadata table. */
function startMetadata(config: TableConfig, schema: HudiStruct, settings: Settings): { starts: IndexStart[]; definitions: IndexDefinitions } {
  let definitions = new IndexDefinitions();
  const order = [MetadataPartition.files, MetadataPartition.columnStats, MetadataPartition.recordIndex, MetadataPartition.bloomFilters, MetadataPartition.partitionStats];
  const starts = order.filter((name) => config.metadataPartitions.includes(name)).map((name) => {
    const start = emptyIndex(name, settings);
    if (name === MetadataPartition.columnStats) {
      const version = statsVersion(config);
      definitions = definitions.with(columnStatsDefinition(columnsToIndex(schema, config.metaFields, version, settings.get), version));
    }
    if (name !== MetadataPartition.recordIndex) {return start;}
    const byPartition = recordIndexKind(settings) === 'partition';
    definitions = definitions.with(recordIndexDefinition(byPartition));
    // Its file groups come with the partitions.
    return byPartition ? { ...start, groups: 0 } : start;
  });
  return { starts, definitions };
}

/** Takes away what an earlier attempt to create the table left, and refuses a table that lost its settings. */
async function removeRemains(storage: WritableStorage): Promise<void> {
  for (const folder of ['.hoodie/timeline', '.hoodie']) {
    const found = (await storage.list(folder)).find(({ name, directory }) => !directory && /^\d{14,17}[._]/u.test(name));
    if (found) {throw new HudiError('INVALID_OPERATION', `${storage.location} has commits of a table whose hoodie.properties is missing`);}
  }
  await removeFolder(storage, METADATA_FOLDER);
}

const exists = (location: string): HudiError<'TABLE_ALREADY_EXISTS'> => new HudiError('TABLE_ALREADY_EXISTS', `There is already a Hudi table at ${location}`);

/** @internal Creates an empty table. The file with its settings comes last, so a table is either complete or not there. */
export async function writeNewTable(location: HudiStorage, schema: HudiStruct, options: CreateTableOptions): Promise<void> {
  const storage = requireWritable(location);
  const { signal, lock: provider } = options;
  const config = newTableConfig(storage.location, schema, options);
  const settings = new Settings(config, takeSettings(options));
  if (await readTableConfig(storage, signal)) {throw exists(storage.location);}
  const lock = await acquireLock(storage, settings, provider, signal);
  try {
    if (await readTableConfig(storage, signal)) {throw exists(storage.location);}
    await removeRemains(storage);
    if (config.metadataPartitions.length > 0) {
      const { starts, definitions } = startMetadata(config, schema, settings);
      if (definitions.names.length > 0) {await definitions.save(storage, config);}
      await new MetadataWriter(storage, config).create(starts);
    }
    await storage.replace(`${config.timelineFolder}/.keep`, new Uint8Array());
    if (!await storage.create(PROPERTIES_FILE, formatProperties(config.properties, 'Written by hudi-typescript'))) {throw exists(storage.location);}
  } finally {
    await lock.release();
  }
}
