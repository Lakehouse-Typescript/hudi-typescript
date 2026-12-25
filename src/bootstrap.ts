import type { StoredRows } from './base-file.js';
import { decodeInstantFile } from './commit-metadata.js';
import { corrupt, HudiError } from './errors.js';
import type { BaseFile } from './file-names.js';
import { relativePath } from './file-uri.js';
import type { FileSlice } from './file-view.js';
import { openHFile } from './hfile.js';
import type { HFileReader } from './hfile.js';
import type { ColumnVector, RowGroupInfo } from './parquet-read.js';
import type { ColumnSummary } from './parquet-write.js';
import type { RangeOf } from './predicate.js';
import { isMetaField } from './schema.js';
import type { HudiField, HudiStruct } from './schema.js';
import type { HudiStorage, StorageStat } from './storage.js';
import type { TableConfig } from './table-config.js';
import { entriesOf, isRecord } from './text.js';
import type { Timeline } from './timeline.js';

/** The commit whose base files only have the meta columns of rows that stay in other files. */
const BOOTSTRAP_INSTANT = '00000000000001';
const INDEX_FILE = `.hoodie/.aux/.bootstrap/.partitions/00000000-0000-0000-0000-000000000000-0_1-0-1_${BOOTSTRAP_INSTANT}.hfile`;

/** @internal A file that a table was made from. */
export interface SourceFile {
  readonly storage: HudiStorage;
  readonly path: string;
  readonly size: number;
  readonly uri: string;
}

interface SourceStatus {
  readonly uri: string;
  readonly length: number | undefined;
}

/** @internal Whether a table may have rows in files that it was made from. */
export function isBootstrapped(config: TableConfig): boolean {
  return Boolean(config.get('hoodie.bootstrap.base.path'));
}

/** @internal False for base files that have all columns of their rows. */
export function isSkeleton({ config }: Pick<Timeline, 'config'>, { instant }: Pick<BaseFile, 'instant'>): boolean {
  return instant === BOOTSTRAP_INSTANT && isBootstrapped(config);
}

/** What Hudi noted about the files that a table was made from. */
class BootstrapIndex {
  private readonly storages = new Map<string, HudiStorage | undefined>();
  private readonly partitions = new Map<string, Promise<ReadonlyMap<string, SourceStatus>>>();

  private constructor(private readonly storage: HudiStorage, private readonly reader: HFileReader, private readonly basePath: string) {}

  /** The folder with the files that the table was made from. Undefined if the table's storage only knows its own files. */
  source(location: string): HudiStorage | undefined {
    if (!this.storages.has(location)) {this.storages.set(location, this.storage.at?.(location));}
    return this.storages.get(location);
  }

  static async open(storage: HudiStorage, signal?: AbortSignal): Promise<BootstrapIndex | undefined> {
    const stat = await storage.stat(INDEX_FILE, signal);
    if (!stat) {return undefined;}
    const reader = await openHFile({ size: stat.size, read: (start, end) => storage.read(INDEX_FILE, { start, end }, signal) });
    const info = reader.fileInfo.get('INDEX_INFO');
    const content = info && decodeInstantFile(info);
    const basePath = isRecord(content) ? content['bootstrapBasePath'] : undefined;
    if (typeof basePath !== 'string') {throw corrupt(`${INDEX_FILE} does not say where the table comes from`);}
    return new BootstrapIndex(storage, reader, basePath);
  }

  /** The address of a file group's source, and the path from there. */
  async find(partition: string, fileId: string): Promise<(SourceStatus & { readonly path: string }) | undefined> {
    let files = this.partitions.get(partition);
    if (!files) {
      files = this.load(partition);
      this.partitions.set(partition, files);
    }
    const status = (await files).get(fileId);
    return status && { ...status, path: relativePath({ location: this.basePath }, status.uri) };
  }

  private async load(partition: string): Promise<ReadonlyMap<string, SourceStatus>> {
    const key = `part=${partition}`;
    const value = (await this.reader.lookup([key])).get(key);
    const content = value && decodeInstantFile(value);
    return new Map(entriesOf(isRecord(content) ? content['fileIdToBootstrapFile'] : undefined).flatMap(([fileId, status]) => {
      const { path, length } = isRecord(status) ? status : {};
      const uri = isRecord(path) ? path['uri'] : undefined;
      return typeof uri === 'string' ? [[fileId, { uri, length: length === null || length === undefined ? undefined : Number(length) }] as const] : [];
    }));
  }
}

const indexes = new WeakMap<Timeline, Promise<BootstrapIndex | undefined>>();

function indexOf(timeline: Timeline, signal: AbortSignal | undefined): Promise<BootstrapIndex | undefined> {
  let index = indexes.get(timeline);
  if (!index) {
    index = BootstrapIndex.open(timeline.storage, signal);
    indexes.set(timeline, index);
    index.catch(() => indexes.delete(timeline));
  }
  return index;
}

/** @internal The addresses of the files that skeleton files stand for, by the paths of these. Plans carry them for other engines. */
export async function sourceUris(timeline: Timeline, slices: Iterable<Pick<FileSlice, 'base'>>, signal?: AbortSignal): Promise<ReadonlyMap<string, string>> {
  const uris = new Map<string, string>();
  for (const { base } of slices) {
    if (!base || !isSkeleton(timeline, base)) {continue;}
    const found = await (await indexOf(timeline, signal))?.find(base.partition, base.fileId);
    if (found) {uris.set(base.path, found.uri);}
  }
  return uris;
}

/** @internal The file with the other columns of a skeleton file. Undefined if the table has lost its notes about them. */
export async function sourceOf(timeline: Timeline, { partition, fileId }: Pick<BaseFile, 'partition' | 'fileId'>, signal?: AbortSignal): Promise<SourceFile | undefined> {
  const index = indexOf(timeline, signal);
  const known = await index;
  const found = await known?.find(partition, fileId);
  if (!known || !found) {return undefined;}
  const { uri, path, length } = found;
  let source: HudiStorage | undefined;
  let stat: StorageStat | undefined;
  let cause: unknown;
  try {
    source = known.source(uri.slice(0, -path.length - 1).replace(/^file:(?:\/\/)?(?=\/)/u, ''));
    stat = await source?.stat(path, signal);
  } catch (error) {
    signal?.throwIfAborted();
    cause = error;
  }
  if (!source || !stat) {
    throw new HudiError('FILE_NOT_FOUND', `The table was bootstrapped from ${uri}, which cannot be read. Pass the folder of these files as bootstrapSource`, { cause });
  }
  if (length !== undefined && stat.size !== length) {throw corrupt(`${uri} has changed since the table was bootstrapped from it`);}
  return { storage: source, path, size: stat.size, uri };
}

/** @internal The meta columns of a skeleton file, next to the columns of the file that it stands for. */
export class BootstrappedFile implements StoredRows {
  readonly schema: HudiStruct;
  readonly rows: number;
  readonly groups: readonly RowGroupInfo[];
  private last: { readonly group: RowGroupInfo; readonly columns: Map<string, ColumnVector> } | undefined;

  /** Columns that a folder tells are never asked from a source that is missing. */
  constructor(private readonly skeleton: StoredRows, private readonly source: StoredRows | undefined, private readonly name: string, private readonly partitionFields: readonly string[]) {
    if (source && source.rows !== skeleton.rows) {throw corrupt(`${name} is for ${skeleton.rows} rows of a file that has ${source.rows}`);}
    this.schema = { ...skeleton.schema, fields: [...skeleton.schema.fields.filter(({ name: column }) => isMetaField(column)), ...source?.schema.fields.filter(({ name: column }) => !isMetaField(column)) ?? []] };
    this.rows = skeleton.rows;
    this.groups = (source ?? skeleton).groups;
  }

  property(key: string): string | undefined {
    return key === 'parquet.avro.schema' ? undefined : this.skeleton.property(key);
  }

  ranges(group: RowGroupInfo): RangeOf {
    const known = this.source?.ranges(group);
    return (name, type) => isMetaField(name) ? undefined : known?.(name, type);
  }

  summary(group: RowGroupInfo, field: HudiField): ColumnSummary | undefined {
    return isMetaField(field.name) ? undefined : this.source?.summary(group, field);
  }

  async readGroup(group: RowGroupInfo, wanted: readonly HudiField[], signal?: AbortSignal): Promise<ColumnVector[]> {
    const { skeleton, source, partitionFields } = this;
    const own = wanted.filter(({ name }) => isMetaField(name));
    const others = wanted.filter(({ name }) => !isMetaField(name));
    const lost = source ? undefined : others.find(({ name }) => !partitionFields.includes(name));
    if (lost) {
      throw new HudiError('FILE_NOT_FOUND', `${this.name} leaves column ${lost.name} to the file that the table was bootstrapped from, and the table has lost its index of these files (${INDEX_FILE})`);
    }
    const [metas, values] = await Promise.all([this.metas(group, own, signal), others.length > 0 ? (source ?? skeleton).readGroup(group, others, signal) : []]);
    let meta = 0;
    let value = 0;
    return wanted.map(({ name }) => (isMetaField(name) ? metas[meta++] : values[value++]) as ColumnVector);
  }

  /** The two files need not have the same row groups. */
  private async metas({ start, rows }: RowGroupInfo, wanted: readonly HudiField[], signal?: AbortSignal): Promise<ColumnVector[]> {
    if (wanted.length === 0) {return [];}
    const parts: ColumnVector[][] = [];
    for (const group of this.skeleton.groups) {
      const from = Math.max(start, group.start) - group.start;
      const to = Math.min(start + rows, group.start + group.rows) - group.start;
      if (from >= to) {continue;}
      const vectors = await this.skeletonGroup(group, wanted, signal);
      parts.push(to - from === group.rows ? vectors : vectors.map((vector) => Array.from({ length: to - from }, (_, row) => vector[from + row])));
    }
    const [first] = parts;
    return first && parts.length === 1 ? first : wanted.map((_, slot) => parts.flatMap((vectors) => Array.from(vectors[slot] as ColumnVector)));
  }

  /** Keeps what it read, because a skeleton has far fewer row groups than its source. */
  private async skeletonGroup(group: RowGroupInfo, wanted: readonly HudiField[], signal?: AbortSignal): Promise<ColumnVector[]> {
    if (this.last?.group !== group) {this.last = { group, columns: new Map() };}
    const { columns } = this.last;
    const missing = wanted.filter(({ name }) => !columns.has(name));
    const found = await this.skeleton.readGroup(group, missing, signal);
    for (const [index, { name }] of missing.entries()) {columns.set(name, found[index] as ColumnVector);}
    return wanted.map(({ name }) => columns.get(name) as ColumnVector);
  }
}
