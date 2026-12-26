import {
  BLOOM_FILTER_FOOTER_KEY, BLOOM_FILTER_TYPE_FOOTER_KEY, createBloomFilter, MAX_RECORD_KEY_FOOTER_KEY, MIN_RECORD_KEY_FOOTER_KEY,
} from './bloom-filter.js';
import type { BloomFilter, BloomFilterType } from './bloom-filter.js';
import { compareUtf8 } from './bytes.js';
import { schemaName } from './create-table.js';
import { invalid } from './errors.js';
import { baseFileName } from './file-names.js';
import { MetadataPartition } from './metadata-table.js';
import { constantVector } from './parquet-read.js';
import type { ColumnVector, PageRange, ParquetFile, RowGroupInfo } from './parquet-read.js';
import { parquetCodec, ParquetFileWriter } from './parquet-write.js';
import type { ColumnSummary, ParquetWriteOptions } from './parquet-write.js';
import { COMMIT_SEQNO_FIELD, FILE_NAME_FIELD, PARTITION_PATH_FIELD, printAvroSchema, RECORD_KEY_FIELD, withMetaFields } from './schema.js';
import type { HudiField, HudiStruct } from './schema.js';
import type { Settings } from './settings.js';

/** @internal A finished base file. */
export interface BaseFileContents {
  readonly name: string;
  readonly bytes: Uint8Array;
  readonly rows: number;
  readonly columns: ReadonlyMap<string, ColumnSummary>;
  readonly bloomFilter?: { readonly type: BloomFilterType; readonly text: string } | undefined;
}

/** @internal The meta columns of rows, apart from those that are the same in the whole file. */
export interface RowMeta {
  readonly keys: ColumnVector;
  /** Undefined for rows that the file's own commit writes. */
  readonly commitTimes?: ColumnVector | undefined;
  readonly seqnos?: ColumnVector | undefined;
}

const megabyte = 1 << 20;
const groupRowLimit = 122_880;

function vectorProperty(schema: HudiStruct): string | undefined {
  const vectors = schema.fields.flatMap(({ name, type }) => typeof type === 'object' && type.type === 'vector'
    ? [`${name}:VECTOR(${type.dimension}${type.element === 'float' ? '' : `, ${type.element.toUpperCase()}`})`] : []);
  return vectors.length > 0 ? vectors.join(',') : undefined;
}

/** @internal How a write lays out its base files. */
export class BaseFileFormat {
  /** What the files hold, meta columns included. */
  readonly stored: HudiStruct;
  readonly maxBytes: number;
  /** The record name in the Avro schemas of files and commits. */
  readonly recordName: string;
  /** The Avro schema of the files. */
  readonly storedText: string;
  private readonly options: ParquetWriteOptions;
  private readonly footer: readonly (readonly [string, string])[];
  readonly hasBloomFilter: boolean;

  /** `schema` are the columns that rows are given with, and `statistics` those that the table keeps statistics of. */
  constructor(readonly settings: Settings, readonly schema: HudiStruct, readonly statistics: readonly HudiField[]) {
    const { config } = settings;
    this.stored = config.metaFields ? withMetaFields(schema) : schema;
    this.maxBytes = settings.number('hoodie.parquet.max.file.size', 120 * megabyte, 1);
    const codec = parquetCodec(settings.get('hoodie.parquet.compression.codec') ?? 'zstd');
    this.options = {
      codec, level: settings.get('hoodie.parquet.compression.level') ?? (codec === 'zstd' ? '1' : undefined),
      pageBytes: settings.number('hoodie.parquet.page.size', megabyte, 1), dictionary: settings.flag('hoodie.parquet.dictionary.enabled', true),
      distinct: new Set([RECORD_KEY_FIELD, COMMIT_SEQNO_FIELD, ...(config.recordKeyFields.length === 1 ? config.recordKeyFields : [])]),
      groupRows: groupRowLimit, summed: new Set(statistics.map(({ name }) => name)),
    };
    this.hasBloomFilter = config.metaFields
      && (settings.flag('hoodie.parquet.bloom.filter.enabled', false) || config.writtenMetadataPartitions.includes(MetadataPartition.bloomFilters) || /BLOOM/iu.test(settings.get('hoodie.index.type') ?? ''));
    this.recordName = schema.name ?? schemaName(config);
    this.storedText = printAvroSchema(this.stored, this.recordName);
    const vectors = vectorProperty(schema);
    this.footer = [
      ['parquet.avro.schema', this.storedText], ['writer.model.name', 'avro'],
      ...(vectors === undefined ? [] : [['hoodie.vector.columns', vectors] as const]),
    ];
  }

  /** Rows per row group, so that the group stays within its share of memory. */
  private groupRows(columns: readonly ColumnVector[], rows: number): number {
    const limit = this.settings.number('hoodie.parquet.block.size', 120 * megabyte, 1);
    const sample = Math.min(rows, 100);
    if (sample === 0) {return groupRowLimit;}
    let bytes = 0;
    for (let index = 0; index < sample; index++) {
      const row = Math.floor(index * rows / sample);
      for (const values of columns) {bytes += roughSize(values[row]);}
    }
    return Math.max(100, Math.min(groupRowLimit, Math.floor(limit / Math.max(1, bytes / sample))));
  }

  create(partition: string, fileId: string, instant: string, token: string): BaseFileBuilder {
    const { settings, stored, options, footer } = this;
    const bloom = this.hasBloomFilter ? keyFilter(settings) : undefined;
    const writer = new ParquetFileWriter(stored, { ...options, groupRows: (columns, rows) => this.groupRows(columns, rows) });
    return new BaseFileBuilder(writer, footer, partition, baseFileName(fileId, token, instant), instant, `${instant}_${token.split('-')[0] as string}_`, settings.config.metaFields, bloom);
  }
}

/** @internal An empty Bloom filter for the keys of a file. */
export function keyFilter(settings: Settings): BloomFilter {
  const type = (settings.get('hoodie.bloom.index.filter.type') ?? 'DYNAMIC_V0').toUpperCase();
  if (type !== 'DYNAMIC_V0' && type !== 'SIMPLE') {throw invalid(`hoodie.bloom.index.filter.type=${type} is not a type of Bloom filter`);}
  return createBloomFilter(
    settings.number('hoodie.index.bloom.num_entries', 60_000, 1), settings.number('hoodie.index.bloom.fpp', 0.000000001),
    settings.number('hoodie.bloom.index.filter.dynamic.max.entries', 100_000, 1), type,
  );
}

function roughSize(value: unknown): number {
  if (typeof value === 'string') {return value.length + 8;}
  if (typeof value !== 'object' || value === null) {return 8;}
  if (value instanceof Uint8Array) {return value.length + 8;}
  let bytes = 8;
  if (Array.isArray(value)) {
    // Long lists tend to hold items of one size.
    const sample = value.slice(0, 20);
    for (const item of sample) {bytes += roughSize(item);}
    return sample.length === 0 ? bytes : bytes * value.length / sample.length;
  }
  if (value instanceof Map) {for (const [key, item] of value as Map<string, unknown>) {bytes += key.length + roughSize(item);} return bytes;}
  for (const item of Object.values(value)) {bytes += roughSize(item);}
  return bytes;
}

/** @internal Writes the rows of one base file. */
export class BaseFileBuilder {
  private written = 0;
  private minKey: string | undefined;
  private maxKey: string | undefined;

  constructor(
    private readonly writer: ParquetFileWriter, private readonly footer: readonly (readonly [string, string])[], private readonly partition: string,
    readonly name: string, private readonly instant: string, private readonly seqnoPrefix: string, private readonly metaFields: boolean,
    private readonly bloom: BloomFilter | undefined,
  ) {}

  get rows(): number {return this.written;}

  /** About how big the file is by now. */
  get size(): number {
    const { size, flushedRows } = this.writer;
    return flushedRows === 0 ? 0 : size * (this.written / flushedRows);
  }

  /** Bytes of memory that finished row groups take. */
  get held(): number {return this.writer.size;}

  append({ keys, commitTimes, seqnos }: RowMeta, columns: readonly ColumnVector[], rows: number): void {
    if (rows === 0) {return;}
    if (!this.metaFields) {
      this.writer.append(columns, rows);
      this.written += rows;
      return;
    }
    const { written, seqnoPrefix } = this;
    this.writer.append([
      commitTimes ?? constantVector(this.instant, rows), seqnos ?? Array.from({ length: rows }, (_, row) => `${seqnoPrefix}${written + row}`),
      keys, constantVector(this.partition, rows), constantVector(this.name, rows), ...columns,
    ], rows);
    this.written += rows;
    this.addKeys(keys, rows);
  }

  /** Whether the file has a Bloom filter, which needs the key of each row. */
  get needsKeys(): boolean {return this.bloom !== undefined;}

  /** Whether row groups of a file can stay as they are. */
  matches(file: ParquetFile): boolean {return this.writer.matches(file);}

  /** Takes over a row group of a file that matches, where that is possible. */
  async copy(
    file: ParquetFile, group: RowGroupInfo, keys: ColumnVector, signal?: AbortSignal,
    update?: { readonly changed: ReadonlyMap<string, ColumnVector>; readonly pages: readonly PageRange[] },
  ): Promise<boolean> {
    const changed = new Map(update?.changed);
    if (this.metaFields) {
      changed.set(FILE_NAME_FIELD, constantVector(this.name, group.rows));
      if (update) {
        changed.set(PARTITION_PATH_FIELD, constantVector(this.partition, group.rows));
        // As in append(), the base file supplies the record keys.
        changed.delete(RECORD_KEY_FIELD);
      }
    }
    if (!await this.writer.copy(file, group, changed, signal, update?.pages)) {return false;}
    this.written += group.rows;
    this.addKeys(keys, group.rows);
    return true;
  }

  private addKeys(keys: ColumnVector, rows: number): void {
    if (!this.bloom) {return;}
    for (let row = 0; row < rows; row++) {
      const key = keys[row] as string;
      this.bloom.add(key);
      if (this.minKey === undefined || compareUtf8(key, this.minKey) < 0) {this.minKey = key;}
      if (this.maxKey === undefined || compareUtf8(key, this.maxKey) > 0) {this.maxKey = key;}
    }
  }

  async finish(signal?: AbortSignal): Promise<BaseFileContents> {
    await this.writer.settle(signal);
    const { bloom, name, footer, minKey, maxKey } = this;
    const text = bloom?.serialize();
    const { bytes, rows, columns } = this.writer.finish([
      ...footer,
      ...(bloom && text !== undefined ? [
        [BLOOM_FILTER_FOOTER_KEY, text], [BLOOM_FILTER_TYPE_FOOTER_KEY, bloom.type],
        ...(minKey === undefined || maxKey === undefined ? [] : [[MIN_RECORD_KEY_FOOTER_KEY, minKey], [MAX_RECORD_KEY_FOOTER_KEY, maxKey]] as const),
      ] as const : []),
    ]);
    return { name, bytes, rows, columns, ...(bloom && text !== undefined && { bloomFilter: { type: bloom.type, text } }) };
  }
}
