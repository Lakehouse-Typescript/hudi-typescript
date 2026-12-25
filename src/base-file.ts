import { BLOOM_FILTER_FOOTER_KEY, BLOOM_FILTER_TYPE_FOOTER_KEY, parseBloomFilter } from './bloom-filter.js';
import { BootstrappedFile, isSkeleton, sourceOf } from './bootstrap.js';
import { UnsupportedHudiFeatureError } from './errors.js';
import type { BaseFile } from './file-names.js';
import { fileUri } from './file-uri.js';
import { LanceFile } from './lance-file.js';
import { ParquetFile, storageSource } from './parquet-read.js';
import type { ColumnVector, RowGroupInfo } from './parquet-read.js';
import type { ColumnSummary } from './parquet-write.js';
import type { RangeOf } from './predicate.js';
import type { HudiField, HudiStruct } from './schema.js';
import type { HudiStorage } from './storage.js';
import type { Timeline } from './timeline.js';

/** @internal An opened base file, whatever its format. */
export interface StoredRows {
  /** What the file holds, taken from the file itself. */
  readonly schema: HudiStruct;
  readonly rows: number;
  readonly groups: readonly RowGroupInfo[];
  /** A text from the file's own metadata. */
  property(key: string): string | undefined;
  /** What is known about the columns of a row group, by their names in the file. */
  ranges(group: RowGroupInfo): RangeOf;
  /** What the file says about one of its columns in a row group. Undefined when it leaves out something. */
  summary(group: RowGroupInfo, field: HudiField): ColumnSummary | undefined;
  readGroup(group: RowGroupInfo, wanted: readonly HudiField[], signal?: AbortSignal): Promise<ColumnVector[]>;
}

/** @internal */
export interface OpenBaseOptions {
  /** Reads the bytes of blobs that are stored in the file. Without it they come back as references into the file. */
  readonly blobContent?: boolean | undefined;
  readonly signal?: AbortSignal | undefined;
}

/** @internal */
export async function openBaseFile(timeline: Timeline, base: BaseFile, options: OpenBaseOptions = {}): Promise<StoredRows> {
  const { storage, config } = timeline;
  if (!isSkeleton(timeline, base)) {return openFile(storage, base, options);}
  const [skeleton, source] = await Promise.all([openFile(storage, base, options), sourceOf(timeline, base, options.signal).then(async (file) => file && openFile(
    file.storage, { ...file, extension: /\.(orc|lance)$/u.exec(file.path)?.[1] ?? 'parquet' }, options))]);
  return new BootstrappedFile(skeleton, source, base.path, config.partitionFields);
}

async function openFile(
  storage: HudiStorage, { path, size, extension }: Pick<BaseFile, 'path' | 'size' | 'extension'>, { blobContent, signal }: OpenBaseOptions,
): Promise<StoredRows> {
  const source = storageSource(storage, path, size, signal);
  if (extension === 'parquet') {return ParquetFile.open(source);}
  if (extension === 'lance') {return LanceFile.open(source, blobContent ? undefined : fileUri(storage, path));}
  throw new UnsupportedHudiFeatureError(`Base files in the ${extension} format cannot be read: ${path}`);
}

/** @internal False only if a file has none of the record keys, as its Bloom filter says. It is not asked where reading the keys is less work. */
export function mightHold(file: StoredRows, keys: Iterable<string>, count: number): boolean {
  if (count > 1000 || file.rows < count * 100) {return true;}
  const text = file.property(BLOOM_FILTER_FOOTER_KEY);
  if (text === undefined) {return true;}
  const filter = parseBloomFilter(text, file.property(BLOOM_FILTER_TYPE_FOOTER_KEY));
  for (const key of keys) {if (filter.mightContain(key)) {return true;}}
  return false;
}
