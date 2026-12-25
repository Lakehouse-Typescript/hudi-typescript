import { corrupt, HudiError, UnsupportedHudiFeatureError } from './errors.js';
import type { TimelineZone } from './instant.js';
import { crc32, formatProperties, parseProperties } from './properties.js';
import { parseAvroSchema, withoutMetaFields } from './schema.js';
import type { HudiStruct } from './schema.js';
import { readIfExists } from './storage.js';
import type { HudiStorage, WritableStorage } from './storage.js';
import { encodeUtf8 } from './text.js';

export type HudiTableType = 'copy-on-write' | 'merge-on-read';

/** @internal */
export const PROPERTIES_FILE = '.hoodie/hoodie.properties';
/** @internal */
export const PROPERTIES_BACKUP = '.hoodie/hoodie.properties.backup';

/** @internal */
export const METADATA_PARTITIONS_KEY = 'hoodie.table.metadata.partitions';
/** @internal */
export const METADATA_INFLIGHT_KEY = 'hoodie.table.metadata.partitions.inflight';

const payloadPackage = 'org.apache.hudi.common.model.';
const eventPayloads = new Set([
  'DefaultHoodieRecordPayload', 'EventTimeAvroPayload', 'PartialUpdateAvroPayload', 'debezium.MySqlDebeziumAvroPayload',
  'debezium.PostgresDebeziumAvroPayload',
].map((name) => payloadPackage + name));
const commitPayloads = new Set([
  'OverwriteWithLatestAvroPayload', 'OverwriteNonDefaultsWithLatestAvroPayload', 'AWSDmsAvroPayload',
].map((name) => payloadPackage + name));
/** @internal */
export const EVENT_TIME_STRATEGY = 'eeb8d96f-b1e4-49fd-bbf8-28ac514178e5';
/** @internal */
export const COMMIT_TIME_STRATEGY = 'ce9acb64-bde0-424c-9b91-f6ebba25356d';
const payloadStrategy = '00000000-0000-0000-0000-000000000000';
const mergeProperty = 'hoodie.record.merge.property.';

/** @internal How rows with the same key become one. */
export interface MergeRules {
  readonly mode: 'commit-time' | 'event-time' | 'custom';
  readonly orderingFields: readonly string[];
  /** Fields of the newer row that hold no value of their own keep the older one. */
  readonly partial?: 'ignore-defaults' | 'fill-unavailable';
  readonly unavailable?: string;
  /** Rows with `marker` in `field` are deletes. */
  readonly deleted?: { readonly field: string; readonly marker: string };
  /** What a custom merge needs, for messages. */
  readonly custom?: string;
}

function list(value: string | undefined): string[] {
  return (value ?? '').split(',').map((item) => item.trim()).filter((item) => item !== '');
}

/** A partition column, with the generator type that a custom key generator gives it. */
export interface PartitionColumn {
  readonly name: string;
  readonly type?: string;
}

/** @internal Reads a list like `region:SIMPLE,time:TIMESTAMP`. */
export function parsePartitionColumns(text: string | undefined): PartitionColumn[] {
  return list(text).map((item) => {
    const [name = '', type] = item.split(':');
    return type === undefined ? { name } : { name, type: type.toUpperCase() };
  });
}

export type KeyGeneratorKind = 'simple' | 'complex' | 'non-partitioned' | 'timestamp' | 'custom' | 'user-provided';

const generatorKinds: Readonly<Record<string, KeyGeneratorKind>> = {
  SIMPLE: 'simple', COMPLEX: 'complex', NON_PARTITION: 'non-partitioned', TIMESTAMP: 'timestamp', CUSTOM: 'custom',
  GLOBAL_DELETE: 'non-partitioned',
};
const generatorClasses: Readonly<Record<string, KeyGeneratorKind>> = {
  SimpleKeyGenerator: 'simple', SimpleAvroKeyGenerator: 'simple', ComplexKeyGenerator: 'complex', ComplexAvroKeyGenerator: 'complex',
  NonpartitionedKeyGenerator: 'non-partitioned', NonpartitionedAvroKeyGenerator: 'non-partitioned',
  TimestampBasedKeyGenerator: 'timestamp', TimestampBasedAvroKeyGenerator: 'timestamp',
  CustomKeyGenerator: 'custom', CustomAvroKeyGenerator: 'custom', GlobalDeleteKeyGenerator: 'non-partitioned',
};

/** @internal The settings in `hoodie.properties`. */
export class TableConfig {
  constructor(readonly properties: ReadonlyMap<string, string>) {}

  get(key: string): string | undefined {
    return this.properties.get(key);
  }

  flag(key: string, fallback = false): boolean {
    const value = this.properties.get(key);
    return value === undefined || value === '' ? fallback : value.toLowerCase() === 'true';
  }

  get name(): string {return this.properties.get('hoodie.table.name') ?? '';}

  get type(): HudiTableType {
    return this.properties.get('hoodie.table.type') === 'MERGE_ON_READ' ? 'merge-on-read' : 'copy-on-write';
  }

  get version(): number {
    const value = Number(this.properties.get('hoodie.table.version') ?? 0);
    if (!Number.isSafeInteger(value) || value < 0) {throw corrupt('hoodie.properties has an invalid hoodie.table.version');}
    return value;
  }

  /** Instants of layout 2 carry their completion time in the file name. */
  get layout(): number {
    const value = Number(this.properties.get('hoodie.timeline.layout.version') ?? (this.version >= 8 ? 2 : 1));
    return this.version >= 8 && value < 2 ? 2 : value;
  }

  get timelineFolder(): string {
    return this.layout >= 2 ? `.hoodie/${this.properties.get('hoodie.timeline.path') || 'timeline'}` : '.hoodie';
  }

  get archiveFolder(): string {
    if (this.layout >= 2) {return `${this.timelineFolder}/${this.properties.get('hoodie.timeline.history.path') || 'history'}`;}
    return `.hoodie/${this.properties.get('hoodie.archivelog.folder') || 'archived'}`.replace(/\/$/u, '');
  }

  get zone(): TimelineZone {
    return this.properties.get('hoodie.table.timeline.timezone')?.toUpperCase() === 'UTC' ? 'utc' : 'local';
  }

  get recordKeyFields(): string[] {return list(this.properties.get('hoodie.table.recordkey.fields'));}

  get orderingFields(): string[] {
    return list(this.properties.get('hoodie.table.ordering.fields') ?? this.properties.get('hoodie.table.precombine.field'));
  }

  /** Partition columns with the generator type a custom key generator gives them. */
  get partitionSpec(): PartitionColumn[] {return parsePartitionColumns(this.properties.get('hoodie.table.partition.fields'));}

  get partitionFields(): string[] {return this.partitionSpec.map(({ name }) => name);}

  get keyGenerator(): KeyGeneratorKind | undefined {
    const type = this.properties.get('hoodie.table.keygenerator.type')?.replace(/_AVRO$/u, '');
    const kind = type ? generatorKinds[type] : undefined;
    if (kind) {return kind;}
    const className = this.properties.get('hoodie.table.keygenerator.class');
    if (className) {return generatorClasses[className.replace(/^org\.apache\.hudi\.keygen\./u, '')] ?? 'user-provided';}
    return type ? 'user-provided' : undefined;
  }

  get metaFields(): boolean {return this.flag('hoodie.populate.meta.fields', true);}

  get dropsPartitionColumns(): boolean {return this.flag('hoodie.datasource.write.drop.partition.columns');}

  get hiveStyle(): boolean {return this.flag('hoodie.datasource.write.hive_style_partitioning');}

  get urlEncoded(): boolean {return this.flag('hoodie.datasource.write.partitionpath.urlencode');}

  get cdc(): boolean {return this.flag('hoodie.table.cdc.enabled');}

  get cdcMode(): string {return (this.properties.get('hoodie.table.cdc.supplemental.logging.mode') ?? 'DATA_BEFORE_AFTER').toUpperCase();}

  get metadataPartitions(): string[] {return list(this.properties.get(METADATA_PARTITIONS_KEY));}

  /** Partitions of the metadata table that someone is building. */
  get inflightMetadataPartitions(): string[] {return list(this.properties.get(METADATA_INFLIGHT_KEY));}

  /** Partitions of the metadata table that writers keep up to date. */
  get writtenMetadataPartitions(): string[] {return [...new Set([...this.metadataPartitions, ...this.inflightMetadataPartitions])];}

  /** Undefined takes a setting away. */
  with(changes: ReadonlyMap<string, string | undefined>): TableConfig {
    const next = new Map(this.properties);
    for (const [key, value] of changes) {if (value === undefined) {next.delete(key);} else {next.set(key, value);}}
    return new TableConfig(next);
  }

  get createSchema(): HudiStruct | undefined {
    const text = this.properties.get('hoodie.table.create.schema');
    return text ? withoutMetaFields(parseAvroSchema(text)) : undefined;
  }

  mergeRules(): MergeRules {
    const { orderingFields } = this;
    const payload = this.properties.get('hoodie.compaction.payload.class') || undefined;
    const strategy = this.properties.get('hoodie.record.merge.strategy.id')
      || this.properties.get('hoodie.compaction.record.merger.strategy') || undefined;
    const mode = this.properties.get('hoodie.record.merge.mode') || undefined;
    if (this.version >= 9) {
      const legacy = this.properties.get('hoodie.table.legacy.payload.class') || undefined;
      if (mode !== undefined || payload === undefined) {return this.currentRules(mode, orderingFields, payload ?? legacy, strategy);}
    }
    if (payload !== undefined && (eventPayloads.has(payload) || commitPayloads.has(payload))) {return payloadRules(payload, orderingFields);}
    if (payload !== undefined) {return { mode: 'custom', orderingFields, custom: payload };}
    if (strategy === EVENT_TIME_STRATEGY) {return { mode: 'event-time', orderingFields };}
    if (strategy === COMMIT_TIME_STRATEGY) {return { mode: 'commit-time', orderingFields };}
    if (strategy !== undefined && strategy !== payloadStrategy) {return { mode: 'custom', orderingFields, custom: `merge strategy ${strategy}` };}
    if (mode !== undefined) {return this.currentRules(mode, orderingFields, payload, strategy);}
    return { mode: orderingFields.length > 0 ? 'event-time' : 'commit-time', orderingFields };
  }

  private currentRules(mode: string | undefined, orderingFields: readonly string[], payload?: string, strategy?: string): MergeRules {
    if (mode === 'CUSTOM') {return { mode: 'custom', orderingFields, custom: payload ?? `merge strategy ${strategy ?? 'unknown'}` };}
    const eventTime = mode === undefined ? orderingFields.length > 0 : mode === 'EVENT_TIME_ORDERING';
    const partial = this.properties.get('hoodie.table.partial.update.mode');
    const field = this.properties.get(`${mergeProperty}hoodie.payload.delete.field`);
    const marker = this.properties.get(`${mergeProperty}hoodie.payload.delete.marker`);
    const unavailable = this.properties.get(`${mergeProperty}hoodie.write.partial.update.unavailable.value`);
    return {
      mode: eventTime ? 'event-time' : 'commit-time', orderingFields,
      ...(partial === 'IGNORE_DEFAULTS' && { partial: 'ignore-defaults' as const }),
      ...(partial === 'FILL_UNAVAILABLE' && { partial: 'fill-unavailable' as const }),
      ...(unavailable !== undefined && { unavailable }),
      ...(field && marker !== undefined && { deleted: { field, marker } }),
    };
  }
}

const debeziumDelete = { field: '_change_operation_type', marker: 'd' };

/** What the payload classes of older tables mean, as Hudi itself translates them on upgrade. */
function payloadRules(payload: string, orderingFields: readonly string[]): MergeRules {
  const mode = eventPayloads.has(payload) ? 'event-time' : 'commit-time';
  switch (payload.slice(payloadPackage.length)) {
    case 'PartialUpdateAvroPayload': case 'OverwriteNonDefaultsWithLatestAvroPayload':
      return { mode, orderingFields, partial: 'ignore-defaults' };
    case 'debezium.PostgresDebeziumAvroPayload': return {
      mode, orderingFields: ['_event_lsn'], partial: 'fill-unavailable', unavailable: '__debezium_unavailable_value',
      deleted: debeziumDelete,
    };
    case 'debezium.MySqlDebeziumAvroPayload': return { mode, orderingFields: ['_event_bin_file', '_event_pos'], deleted: debeziumDelete };
    case 'AWSDmsAvroPayload': return { mode, orderingFields, deleted: { field: 'Op', marker: 'D' } };
    default: return { mode, orderingFields };
  }
}

/** @internal The checksum Hudi keeps in `hoodie.table.checksum`. */
export function tableChecksum(properties: ReadonlyMap<string, string>): string {
  const database = properties.get('hoodie.database.name') ?? '';
  return String(crc32(encodeUtf8(`${database}.${properties.get('hoodie.table.name') ?? ''}`)));
}

/** @internal */
export const readableVersions = { from: 3, to: 9 } as const;

/** @internal Reads a table's settings. Undefined when there is no table. */
export async function readTableConfig(storage: HudiStorage, signal?: AbortSignal): Promise<TableConfig | undefined> {
  // A writer that replaces the file keeps the last good copy next to it for the time in between.
  for (const file of [PROPERTIES_FILE, PROPERTIES_BACKUP, PROPERTIES_FILE]) {
    const bytes = await readIfExists(storage, file, signal);
    if (!bytes) {continue;}
    const properties = parseProperties(bytes);
    if (!properties.has('hoodie.table.name')) {continue;}
    const checksum = properties.get('hoodie.table.checksum');
    if (checksum !== undefined && checksum !== tableChecksum(properties)) {continue;}
    return new TableConfig(properties);
  }
  const present = await storage.stat(PROPERTIES_FILE, signal);
  if (present) {throw corrupt(`${storage.location}/${PROPERTIES_FILE} is incomplete`);}
  return undefined;
}

/** @internal Changes settings of a table. */
export async function changeTableConfig(storage: WritableStorage, config: TableConfig, changes: ReadonlyMap<string, string | undefined>): Promise<TableConfig> {
  const next = config.with(new Map([...changes, ['hoodie.table.checksum', tableChecksum(config.properties)]]));
  await storage.replace(PROPERTIES_FILE, formatProperties(next.properties, 'Written by hudi-typescript'));
  return next;
}

/** @internal */
export function checkReadable(config: TableConfig, location: string): void {
  const { version } = config;
  if (version > readableVersions.to) {
    throw new UnsupportedHudiFeatureError(`${location} has table version ${version}. This package reads versions up to ${readableVersions.to}`);
  }
  const format = config.get('hoodie.table.format');
  if (format && format !== 'native') {throw new UnsupportedHudiFeatureError(`${location} keeps its metadata in the ${format} format`);}
}

/** @internal */
export function noTable(location: string): HudiError<'TABLE_NOT_FOUND'> {
  return new HudiError('TABLE_NOT_FOUND', `No Hudi table at ${location}`);
}
