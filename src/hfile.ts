import { parquetReadValues, parquetWriteCompression } from 'parquet-typescript/internal';
import { parseBloomFilter } from './bloom-filter.js';
import type { BloomFilter } from './bloom-filter.js';
import { compareBytes, decodeUtf8, encodeUtf8, writeUtf8 } from './bytes.js';
import { corrupt, type HudiError, invalid, UnsupportedHudiFeatureError } from './errors.js';

/** @internal Random access to the bytes of an HFile. `end` is exclusive. */
export interface HFileSource {
  readonly size: number;
  read(start: number, end: number): Promise<Uint8Array>;
}

/** @internal One record. `value` may share memory with the block it was read from. */
export interface HFileEntry {
  readonly key: string;
  readonly value: Uint8Array;
}

export interface HFileWriteOptions {
  /** Hudi's own default is `gzip`. */
  readonly compression?: 'none' | 'gzip';
  /** Bytes of records per block before compression. The default is 1 MiB, as in Hudi. */
  readonly blockSize?: number;
  /** Entries for the file info block, such as `schema`. */
  readonly fileInfo?: ReadonlyMap<string, Uint8Array>;
  /** Meta blocks by name, such as `bloomFilter`. */
  readonly metaBlocks?: ReadonlyMap<string, Uint8Array>;
  /** Creation time to record, in epoch milliseconds. The default is now. */
  readonly createdAt?: number;
}

/** File info key of the Avro schema of the values. */
export const HFILE_SCHEMA_KEY = 'schema';
/** File info key of the smallest record key. Hudi writes it together with a Bloom filter. */
export const HFILE_MIN_RECORD_KEY = 'minRecordKey';
/** File info key of the largest record key. */
export const HFILE_MAX_RECORD_KEY = 'maxRecordKey';
/** File info key of the type of the Bloom filter. */
export const HFILE_BLOOM_FILTER_TYPE_KEY = 'bloomFilterTypeCode';
/** Name of the meta block with the serialized Bloom filter. */
export const HFILE_BLOOM_FILTER_BLOCK = 'bloomFilter';

const infoLastKey = 'hfile.LASTKEY';
const infoAverageKeyLength = 'hfile.AVG_KEY_LEN';
const infoAverageValueLength = 'hfile.AVG_VALUE_LEN';
const infoCreatedAt = 'hfile.CREATE_TIME_TS';
const infoMaxTagsLength = 'hfile.MAX_TAGS_LEN';
const infoKeyValueVersion = 'KEY_VALUE_VERSION';
const infoMaxTimestamp = 'MAX_MEMSTORE_TS_KEY';
const reservedInfo: ReadonlySet<string> = new Set([
  infoLastKey, infoAverageKeyLength, infoAverageValueLength, infoCreatedAt, infoKeyValueVersion, infoMaxTimestamp,
]);

type BlockType = 'DATABLK*' | 'METABLKc' | 'IDXLEAF2' | 'IDXINTE2' | 'IDXROOT2' | 'FILEINF2' | 'TRABLK"$';

const trailerSize = 4096;
const headerSize = 33;
const bytesPerChecksum = 16 * 1024;
/** Column family length, timestamp and type, which follow the row in every key. */
const keySuffixSize = 10;
/** Everything around the row and the value of one record. */
const entryOverhead = 8 + 2 + keySuffixSize + 1;
/** Rows have a signed 16-bit length in Java. */
const maxRowLength = 0x7fff;
/** An index larger than this gets another level, as in HBase. */
const maxIndexBlockSize = 128 * 1024;
const comparatorName = 'org.apache.hudi.io.storage.HoodieHBaseKVComparator';

const codecGzip = 1;
const codecNone = 2;
const codecNames = ['LZO', 'GZIP', 'NONE', 'SNAPPY', 'LZ4', 'BZIP2', 'ZSTD'];

/** Bytes fetched from the end of a file at once. Many metadata files are smaller than that. */
const tailSize = 64 * 1024;
const maxRunSize = 4 * 1024 * 1024;
const maxReadAhead = 16;

/** Where a block starts, how long it is on disk, and a key no greater than the first one in it. */
interface IndexEntry {
  readonly key: Uint8Array;
  readonly offset: number;
  readonly size: number;
}

/** Opens an HFile. This reads the end of the file: its index, its file info and its trailer. */
export async function openHFile(source: HFileSource): Promise<HFileReader> {
  const { size } = source;
  if (size < trailerSize) {throw corrupt(`An HFile of ${size} bytes has no trailer`);}
  let tailStart = Math.max(0, size - tailSize);
  let tail = await readExactly(source, tailStart, size);
  const trailer = readTrailer(tail.subarray(tail.length - trailerSize));
  const end = size - trailerSize;
  if (!(trailer.loadOnOpenOffset < end)) {
    throw corrupt(`The index of an HFile of ${size} bytes cannot start at ${trailer.loadOnOpenOffset}`);
  }
  if (trailer.loadOnOpenOffset < tailStart) {
    const missing = await readExactly(source, trailer.loadOnOpenOffset, tailStart);
    const longer = new Uint8Array(missing.length + tail.length);
    longer.set(missing);
    longer.set(tail, missing.length);
    tail = longer;
    tailStart = trailer.loadOnOpenOffset;
  }
  return checkBounds(() => new HFileReader(source, trailer, tail, tailStart));
}

/** Reads an HFile that is already in memory, such as the contents of a log block. */
export function readHFileBytes(bytes: Uint8Array): Promise<HFileReader> {
  return openHFile({ size: bytes.length, read: (start, end) => Promise.resolve(bytes.subarray(start, end)) });
}

/** A sorted file of keys and values, the format of Hudi's metadata table. */
export class HFileReader {
  readonly entryCount: number;
  /** Values by name, including those that Hudi adds: {@link HFILE_SCHEMA_KEY} and others. */
  readonly fileInfo: ReadonlyMap<string, Uint8Array>;
  readonly #source: HFileSource;
  readonly #tail: Uint8Array;
  readonly #tailStart: number;
  readonly #codec: number;
  readonly #indexLevels: number;
  readonly #dataIndex: readonly IndexEntry[];
  readonly #metaIndex: ReadonlyMap<string, IndexEntry>;
  readonly #dataEnd: number;
  readonly #lastRow: Uint8Array | undefined;
  readonly #indexBlocks = new Map<number, readonly IndexEntry[]>();
  #bloomFilter: BloomFilter | undefined;

  /** @internal Use {@link openHFile}. */
  constructor(source: HFileSource, trailer: Trailer, tail: Uint8Array, tailStart: number) {
    this.entryCount = trailer.entryCount;
    this.#source = source;
    this.#tail = tail;
    this.#tailStart = tailStart;
    this.#codec = trailer.codec;
    this.#indexLevels = trailer.indexLevels;
    this.#dataEnd = trailer.loadOnOpenOffset;

    let offset = trailer.loadOnOpenOffset;
    const next = (type: BlockType): Uint8Array => {
      const block = readBlock(tail, offset - tailStart, tail.length - trailerSize, offset, type, this.#codec);
      offset += block.size;
      return block.data;
    };
    // hudi-rs puts an entry into the index of a file without records, but counts none.
    const mayHaveRest = trailer.indexLevels > 1 || trailer.entryCount === 0;
    const dataIndex = readRootIndex(next('IDXROOT2'), trailer.dataIndexCount, mayHaveRest);
    this.#dataIndex = sortIndex(dataIndex.map((entry) => ({ ...entry, key: rowOf(entry.key) })));
    this.#metaIndex = new Map(readRootIndex(next('IDXROOT2'), trailer.metaIndexCount, false)
      .map((entry) => [decodeUtf8(entry.key, true), entry]));
    this.fileInfo = readFileInfo(next('FILEINF2'));
    const lastKey = this.fileInfo.get(infoLastKey);
    this.#lastRow = lastKey && lastKey.length > 0 ? rowOf(lastKey) : undefined;
    checkFileInfo(this.fileInfo);
    if (this.entryCount > 0 !== dataIndex.length > 0) {
      throw corrupt(`An HFile of ${this.entryCount} entries cannot have ${dataIndex.length} blocks in its index`);
    }
  }

  /** Every record in key order. */
  async *entries(): AsyncGenerator<HFileEntry, void, undefined> {
    for await (const batch of this.entryBatches()) {yield* batch;}
  }

  /** Every record in key order, one array per block. Faster than {@link entries} for whole files. */
  async *entryBatches(): AsyncGenerator<HFileEntry[], void, undefined> {
    let count = 0;
    for await (const cells of this.#dataBlocks((index) => index)) {
      const batch: HFileEntry[] = [];
      while (cells.next()) {batch.push({ key: cells.key(), value: cells.value() });}
      count += batch.length;
      yield batch;
    }
    if (count !== this.entryCount) {throw corrupt(`An HFile of ${this.entryCount} entries holds ${count}`);}
  }

  /**
   * Finds records by their exact keys, which must be sorted as {@link compareUtf8} sorts them. Reads only blocks that
   * may hold one of the keys. Missing keys are not in the result; of several records with one key, it has the first.
   */
  async lookup(sortedKeys: readonly string[]): Promise<Map<string, Uint8Array>> {
    const found = new Map<string, Uint8Array>();
    let wanted = toRows(sortedKeys).filter(({ row }) => !this.#lastRow || compareRows(row, this.#lastRow) <= 0);
    if (wanted.length === 0 || this.entryCount === 0) {return found;}
    let blocks = await this.#findBlocks((index) => selectForKeys(index, wanted));
    const filter = await this.#loadBloomFilter(blocks);
    if (filter) {
      wanted = wanted.filter(({ key }) => filter.mightContain(key));
      blocks = await this.#findBlocks((index) => selectForKeys(index, wanted));
    }
    let position = 0;
    let read = 0;
    for await (const cells of this.#readDataBlocks(blocks)) {
      const limit = blocks[++read]?.key;
      let end = position;
      while (end < wanted.length && !(limit && compareRows(wanted[end]!.row, limit) >= 0)) {end++;}
      const hits: HFileEntry[] = [];
      let size = 0;
      while (position < end && cells.next()) {
        let order = cells.compareRow(wanted[position]!.row);
        while (order > 0 && ++position < end) {order = cells.compareRow(wanted[position]!.row);}
        if (order !== 0) {continue;}
        const value = cells.value();
        hits.push({ key: wanted[position++]!.key, value });
        size += value.length;
      }
      position = end;
      // A few small values must not keep the whole block in memory.
      const copy = size * 2 < cells.size;
      for (const { key, value } of hits) {found.set(key, copy ? new Uint8Array(value) : value);}
    }
    return found;
  }

  /**
   * Finds the records whose key starts with one of the prefixes, which must be sorted as {@link compareUtf8} sorts
   * them. A record that matches several prefixes comes once.
   */
  async *lookupPrefixes(sortedPrefixes: readonly string[]): AsyncGenerator<HFileEntry, void, undefined> {
    const prefixes: Uint8Array[] = [];
    for (const { row } of toRows(sortedPrefixes)) {
      const previous = prefixes.at(-1);
      if (!previous || !startsWith(row, previous)) {prefixes.push(row);}
    }
    let position = 0;
    for await (const cells of this.#dataBlocks((index) => selectForPrefixes(index, prefixes))) {
      while (position < prefixes.length && cells.next()) {
        while (position < prefixes.length && !cells.rowStartsWith(prefixes[position]!)
          && cells.compareRow(prefixes[position]!) > 0) {position++;}
        if (position < prefixes.length && cells.rowStartsWith(prefixes[position]!)) {
          yield { key: cells.key(), value: cells.value() };
        }
      }
    }
  }

  /** The contents of a meta block, or undefined when the file has none of that name. */
  async metaBlock(name: string): Promise<Uint8Array | undefined> {
    const entry = this.#metaIndex.get(name);
    if (!entry) {return undefined;}
    for await (const { data } of this.#readBlocks([entry], 'METABLKc')) {return data;}
    return undefined;
  }

  /** The Bloom filter of the record keys, or undefined when the file has none. */
  async bloomFilter(): Promise<BloomFilter | undefined> {
    const type = this.fileInfo.get(HFILE_BLOOM_FILTER_TYPE_KEY);
    if (!this.#bloomFilter && type) {
      const block = await this.metaBlock(HFILE_BLOOM_FILTER_BLOCK);
      this.#bloomFilter = block && parseBloomFilter(decodeUtf8(block), decodeUtf8(type));
    }
    return this.#bloomFilter;
  }

  /** Loads the Bloom filter unless the blocks it could rule out are no larger than the filter itself. */
  async #loadBloomFilter(blocks: readonly IndexEntry[]): Promise<BloomFilter | undefined> {
    const size = blocks.reduce((sum, block) => sum + block.size, 0);
    const filterSize = this.#metaIndex.get(HFILE_BLOOM_FILTER_BLOCK)?.size ?? Infinity;
    return this.#bloomFilter ?? (filterSize < size ? await this.bloomFilter() : undefined);
  }

  /** Walks down the index and returns the data blocks that `select` picks on every level. */
  async #findBlocks(
    select: (index: readonly IndexEntry[]) => readonly IndexEntry[],
  ): Promise<readonly IndexEntry[]> {
    let entries = select(this.#dataIndex);
    for (let level = this.#indexLevels; level > 1; level--) {
      const missing = entries.filter(({ offset }) => !this.#indexBlocks.has(offset));
      for await (const { entry, data } of this.#readBlocks(missing, level > 2 ? 'IDXINTE2' : 'IDXLEAF2')) {
        this.#indexBlocks.set(entry.offset, readLeafIndex(data, entry.offset));
      }
      entries = select(entries.flatMap(({ offset }) => this.#indexBlocks.get(offset)!));
    }
    return entries;
  }

  async *#dataBlocks(select: (index: readonly IndexEntry[]) => readonly IndexEntry[]): AsyncGenerator<Cells> {
    if (this.entryCount > 0) {yield* this.#readDataBlocks(await this.#findBlocks(select));}
  }

  async *#readDataBlocks(entries: readonly IndexEntry[]): AsyncGenerator<Cells> {
    for await (const { entry, data } of this.#readBlocks(entries, 'DATABLK*')) {yield new Cells(data, entry);}
  }

  /** Reads blocks in order. Neighbours share a request, and later requests start while earlier blocks are in use. */
  async *#readBlocks(
    entries: readonly IndexEntry[], type: BlockType,
  ): AsyncGenerator<{ readonly entry: IndexEntry; readonly data: Uint8Array }> {
    const runs: { readonly start: number; end: number; readonly entries: IndexEntry[] }[] = [];
    for (const entry of entries) {
      const end = entry.offset + entry.size;
      if (entry.offset < 0 || entry.size < headerSize || end > this.#dataEnd) {
        throw corrupt(`An HFile block of ${entry.size} bytes cannot start at ${entry.offset}`);
      }
      const run = runs.at(-1);
      if (run && run.end === entry.offset && end - run.start <= maxRunSize) {
        run.entries.push(entry);
        run.end = end;
      } else {
        runs.push({ start: entry.offset, end, entries: [entry] });
      }
    }
    const pending: Promise<Uint8Array>[] = [];
    let pendingSize = 0;
    let started = 0;
    for (const run of runs) {
      while (started < runs.length && (pending.length === 0
        || (pending.length < maxReadAhead && pendingSize < maxRunSize * 2))) {
        const { start, end } = runs[started++]!;
        const read = this.#read(start, end);
        read.catch(() => undefined);
        pending.push(read);
        pendingSize += end - start;
      }
      const bytes = await pending.shift()!;
      pendingSize -= run.end - run.start;
      for (const entry of run.entries) {
        const start = entry.offset - run.start;
        const { data, size } = checkBounds(() => readBlock(
          bytes, start, start + entry.size, entry.offset, type, this.#codec,
        ));
        if (size !== entry.size) {
          throw corrupt(`The HFile block at ${entry.offset} has ${size} bytes, not ${entry.size}`);
        }
        yield { entry, data };
      }
    }
  }

  async #read(start: number, end: number): Promise<Uint8Array> {
    if (start >= this.#tailStart) {return this.#tail.subarray(start - this.#tailStart, end - this.#tailStart);}
    return readExactly(this.#source, start, end);
  }
}

/** The records of one data block. {@link next} moves to a record and checks that it lies inside the block. */
class Cells {
  readonly #bytes: Uint8Array;
  readonly #block: IndexEntry;
  #next = 0;
  #rowStart = 0;
  #rowEnd = 0;
  #valueStart = 0;
  #valueEnd = 0;

  constructor(bytes: Uint8Array, block: IndexEntry) {
    this.#bytes = bytes;
    this.#block = block;
  }

  get size(): number {
    return this.#bytes.length;
  }

  next(): boolean {
    const bytes = this.#bytes;
    const start = this.#next;
    if (start === bytes.length) {return false;}
    const keyLength = readInt32(bytes, start);
    const valueLength = readInt32(bytes, start + 4);
    this.#rowStart = start + 10;
    this.#rowEnd = this.#rowStart + ((bytes[start + 8]! << 8) | bytes[start + 9]!);
    this.#valueStart = start + 8 + keyLength;
    this.#valueEnd = this.#valueStart + valueLength;
    this.#next = this.#valueEnd + 1;
    // The last byte is the timestamp of HBase's in-memory store. Files where it is not zero are rejected on opening.
    if (!(this.#rowEnd <= this.#valueStart) || !(valueLength >= 0) || bytes[this.#valueEnd] !== 0) {
      throw corrupt(`Invalid record at ${start} in the HFile block at ${this.#block.offset}`);
    }
    if (start === 0 && this.compareRow(this.#block.key) < 0) {
      throw corrupt(`The HFile block at ${this.#block.offset} starts before its index key`);
    }
    return true;
  }

  key(): string {
    return decodeUtf8(this.#bytes.subarray(this.#rowStart, this.#rowEnd));
  }

  value(): Uint8Array {
    return this.#bytes.subarray(this.#valueStart, this.#valueEnd);
  }

  compareRow(row: Uint8Array): number {
    return compareBytes(this.#bytes, this.#rowStart, this.#rowEnd, row, 0, row.length);
  }

  rowStartsWith(prefix: Uint8Array): boolean {
    const end = this.#rowStart + prefix.length;
    return end <= this.#rowEnd && compareBytes(this.#bytes, this.#rowStart, end, prefix, 0, prefix.length) === 0;
  }
}

interface Trailer {
  readonly loadOnOpenOffset: number;
  readonly dataIndexCount: number;
  readonly metaIndexCount: number;
  readonly entryCount: number;
  readonly indexLevels: number;
  readonly codec: number;
}

function readTrailer(bytes: Uint8Array): Trailer {
  if (!hasMagic(bytes, 0, 'TRABLK"$')) {throw corrupt('The file does not end with the trailer of an HFile');}
  const version = (bytes[trailerSize - 3]! << 16) | (bytes[trailerSize - 2]! << 8) | bytes[trailerSize - 1]!;
  if (version === 1 || version === 2) {throw new UnsupportedHudiFeatureError(`HFiles of version ${version}`);}
  if (version !== 3) {throw corrupt(`Unknown HFile version ${version}`);}
  const numbers: number[] = [];
  for (const { field, value } of readDelimitedMessage(bytes, 8)) {
    if (typeof value === 'number') {
      numbers[field] = value;
    } else if (field === 13 && value.length > 0) {
      throw new UnsupportedHudiFeatureError('Encrypted HFiles are not supported');
    }
  }
  const trailer = {
    loadOnOpenOffset: numbers[2] ?? 0,
    dataIndexCount: numbers[5] ?? 0,
    metaIndexCount: numbers[6] ?? 0,
    entryCount: numbers[7] ?? 0,
    indexLevels: numbers[8] ?? 0,
    codec: numbers[12] ?? codecNone,
  };
  if (trailer.indexLevels < 1 || trailer.indexLevels > 16 || trailer.entryCount > Number.MAX_SAFE_INTEGER) {
    throw corrupt(`Invalid HFile trailer: ${JSON.stringify(trailer)}`);
  }
  const codec = codecNames[trailer.codec];
  if (codec === undefined) {throw corrupt(`Unknown HFile compression codec ${trailer.codec}`);}
  if (codec === 'LZO' || codec === 'BZIP2') {
    throw new UnsupportedHudiFeatureError(`HFiles compressed with ${codec} are not supported`);
  }
  return trailer;
}

/** Reads one block that starts at `start` and must end by `limit`. `position` is its offset in the file. */
function readBlock(
  bytes: Uint8Array, start: number, limit: number, position: number, type: BlockType, codec: number,
): { readonly data: Uint8Array; readonly size: number } {
  const fail = (reason: string, cause?: unknown): HudiError =>
    corrupt(`The HFile block at ${position} ${reason}`, cause);
  if (limit - start < headerSize) {throw fail('is truncated');}
  if (!hasMagic(bytes, start, type)) {
    if (hasMagic(bytes, start, 'DATABLKE')) {
      throw new UnsupportedHudiFeatureError('HFiles with encoded data blocks are not supported');
    }
    throw fail(`does not start with ${type}`);
  }
  const view = new DataView(bytes.buffer, bytes.byteOffset + start, limit - start);
  const size = headerSize + view.getInt32(8);
  const plainSize = view.getInt32(12);
  const checksumType = view.getUint8(24);
  const chunkSize = view.getInt32(25);
  const dataEnd = view.getInt32(29);
  const checksumSize = Math.ceil(dataEnd / chunkSize) * 4;
  // Files without checksums usually have the space for them. The first releases of Hudi's own writer left it out.
  const isComplete = size === dataEnd + checksumSize || (checksumType === 0 && size === dataEnd);
  if (dataEnd < headerSize || chunkSize < 1 || !isComplete) {throw fail('has impossible sizes');}
  if (size > limit - start) {throw fail(`runs past the end of its section by ${size - (limit - start)} bytes`);}
  if (checksumType > 2) {throw fail(`has the unknown checksum type ${checksumType}`);}
  // hudi-rs declares CRC32C but leaves the checksums zero.
  if (checksumType !== 0 && bytes.subarray(start + dataEnd, start + size).some((byte) => byte !== 0)) {
    const table = checksumType === 1 ? crc32Table() : crc32cTable();
    for (let chunk = 0; chunk * chunkSize < dataEnd; chunk++) {
      const chunkEnd = Math.min(dataEnd, (chunk + 1) * chunkSize);
      if (checksum(table, bytes, start + chunk * chunkSize, start + chunkEnd) !== view.getInt32(dataEnd + chunk * 4)) {
        throw fail(`does not match its checksum for bytes ${chunk * chunkSize} to ${chunkEnd}`);
      }
    }
  }
  const stored = bytes.subarray(start + headerSize, start + dataEnd);
  let data = stored;
  if (codec !== codecNone) {
    try {
      data = decompress(codec, stored, plainSize);
    } catch (error) {
      if (error instanceof Error && 'code' in error && error.code === 'UNSUPPORTED_FEATURE') {
        throw new UnsupportedHudiFeatureError(`HFiles compressed with ${codecNames[codec]} cannot be read here`);
      }
      throw fail('cannot be decompressed', error);
    }
  }
  if (data.length !== plainSize) {throw fail(`holds ${data.length} bytes, not ${plainSize}`);}
  // Node's Buffer differs in slice(), so nothing below may see one.
  return { data: new Uint8Array(data.buffer, data.byteOffset, data.length), size };
}

function decompress(codec: number, bytes: Uint8Array, size: number): Uint8Array {
  const compressors = parquetReadValues.parquetCompressors;
  const { GZIP, LZ4, SNAPPY, ZSTD } = compressors as Required<typeof compressors>;
  switch (codecNames[codec]) {
    case 'GZIP':
      return GZIP(bytes, size);
    case 'LZ4':
      return LZ4(bytes, size);
    case 'SNAPPY':
      return readHadoopChunks(bytes, size, (chunk) => SNAPPY(chunk, readVarint(chunk, 0).value));
    default:
      return hasMagic(bytes, 0, zstdMagic) ? ZSTD(bytes, size) : readHadoopChunks(bytes, size, ZSTD);
  }
}

const zstdMagic = '\x28\xb5\x2f\xfd';

/** Hadoop's framing: the size of a block, then chunks with their compressed size until the block is complete. */
function readHadoopChunks(
  bytes: Uint8Array, size: number, decode: (chunk: Uint8Array, limit: number) => Uint8Array,
): Uint8Array {
  const output = new Uint8Array(size);
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.length);
  let position = 0;
  let offset = 0;
  while (offset < bytes.length) {
    const end = position + view.getUint32(offset);
    offset += 4;
    while (position < end) {
      const start = offset + 4;
      offset = start + view.getUint32(offset);
      const chunk = decode(bytes.subarray(start, offset), end - position);
      if (offset > bytes.length || chunk.length === 0) {throw corrupt('Invalid compressed chunk');}
      output.set(chunk, position);
      position += chunk.length;
    }
  }
  if (position !== size) {throw corrupt(`Expected ${size} bytes, not ${position}`);}
  return output;
}

/** Reads the entries of a root or meta index. HBase adds the middle key to the root of an index of several levels. */
function readRootIndex(data: Uint8Array, count: number, mayHaveRest: boolean): IndexEntry[] {
  const view = new DataView(data.buffer, data.byteOffset, data.length);
  const entries: IndexEntry[] = [];
  let offset = 0;
  for (let index = 0; index < count; index++) {
    const lengthOffset = offset + 12;
    const { value: length, end } = readHadoopVarint(view, lengthOffset);
    if (length < 0 || end + length > data.length) {throw corrupt(`Entry ${index} of an HFile index is truncated`);}
    entries.push({
      key: data.subarray(end, end + length), offset: readInt64(view, offset), size: view.getInt32(offset + 8),
    });
    offset = end + length;
  }
  if (!mayHaveRest && offset !== data.length) {
    throw corrupt(`An HFile index of ${count} entries has ${data.length - offset} bytes left`);
  }
  return entries;
}

/** Reads a leaf or intermediate index block: a list of entry offsets, then the entries. */
function readLeafIndex(data: Uint8Array, position: number): IndexEntry[] {
  return checkBounds(() => {
    const view = new DataView(data.buffer, data.byteOffset, data.length);
    const count = view.getInt32(0);
    const first = 4 + (count + 1) * 4;
    const entries: IndexEntry[] = [];
    let start = first + view.getInt32(4);
    for (let index = 0; index < count; index++) {
      const end = first + view.getInt32(8 + index * 4);
      if (start < first || end < start + 14 || end > data.length) {
        throw corrupt(`Entry ${index} of the HFile index block at ${position} has impossible bounds`);
      }
      entries.push({
        key: rowOf(data.subarray(start + 12, end)), offset: readInt64(view, start), size: view.getInt32(start + 8),
      });
      start = end;
    }
    return sortIndex(entries);
  });
}

/** Blocks are looked up in byte order. Older writers could sort keys as UTF-16, so the index may need sorting. */
function sortIndex(entries: IndexEntry[]): IndexEntry[] {
  const ordered = entries.every((entry, index) => index === 0 || compareRows(entries[index - 1]!.key, entry.key) <= 0);
  return ordered ? entries : entries.sort((a, b) => compareRows(a.key, b.key));
}

/** The row inside a key: a length of two bytes, the row, and more fields that Hudi does not use. */
function rowOf(key: Uint8Array): Uint8Array {
  const end = 2 + ((key[0]! << 8) | key[1]!);
  if (key.length < 2 || end > key.length) {throw corrupt(`An HFile key of ${key.length} bytes cannot hold its row`);}
  return key.subarray(2, end);
}

function readFileInfo(data: Uint8Array): ReadonlyMap<string, Uint8Array> {
  if (!hasMagic(data, 0, 'PBUF')) {throw corrupt('The file info of an HFile does not start with PBUF');}
  const info = new Map<string, Uint8Array>();
  for (const { field, value } of readDelimitedMessage(data, 4)) {
    if (field !== 1 || typeof value === 'number') {continue;}
    const pair: (Uint8Array | undefined)[] = [];
    for (const part of readMessage(value)) {
      if (typeof part.value !== 'number') {pair[part.field] = part.value;}
    }
    if (!pair[1] || !pair[2]) {throw corrupt('An entry in the file info of an HFile is incomplete');}
    info.set(decodeUtf8(pair[1]), pair[2]);
  }
  return info;
}

function checkFileInfo(info: ReadonlyMap<string, Uint8Array>): void {
  const isZero = (name: string): boolean => info.get(name)?.every((byte) => byte === 0) ?? true;
  if (!isZero(infoKeyValueVersion) && !isZero(infoMaxTimestamp)) {
    throw new UnsupportedHudiFeatureError('HFiles with MVCC timestamps are not supported');
  }
  if (info.has(infoMaxTagsLength)) {throw new UnsupportedHudiFeatureError('HFiles with cell tags are not supported');}
}

interface WantedRow {
  readonly key: string;
  readonly row: Uint8Array;
}

function toRows(sortedKeys: readonly string[]): WantedRow[] {
  const rows: WantedRow[] = [];
  let buffer = new Uint8Array();
  let used = 0;
  for (const key of sortedKeys) {
    if (used + key.length * 3 > buffer.length) {
      buffer = new Uint8Array(Math.max(sortedKeys.length > 100 ? 64 * 1024 : 0, key.length * 3));
      used = 0;
    }
    const row = buffer.subarray(used, writeUtf8(key, buffer, used));
    used += row.length;
    const previous = rows.at(-1);
    if (previous && compareRows(previous.row, row) > 0) {
      throw invalid(`Keys must be sorted by their UTF-8 bytes: ${JSON.stringify(key)} comes too late`);
    }
    rows.push({ key, row });
  }
  return rows;
}

/** The last block that starts at or before each key. */
function selectForKeys(index: readonly IndexEntry[], wanted: readonly WantedRow[]): IndexEntry[] {
  const selected: IndexEntry[] = [];
  let next = 0;
  for (const { row } of wanted) {
    const end = firstIndex(index, next, (entry) => compareRows(entry.key, row) > 0);
    if (end === next) {continue;}
    selected.push(index[end - 1]!);
    next = end;
  }
  return selected;
}

/** The blocks that start with each prefix, and the block before them, which may end with it. */
function selectForPrefixes(index: readonly IndexEntry[], prefixes: readonly Uint8Array[]): IndexEntry[] {
  const selected: IndexEntry[] = [];
  let next = 0;
  for (const prefix of prefixes) {
    let position = firstIndex(index, next, (entry) => compareRows(entry.key, prefix) >= 0);
    if (position > next) {selected.push(index[position - 1]!);}
    while (position < index.length && startsWith(index[position]!.key, prefix)) {selected.push(index[position++]!);}
    next = position;
  }
  return selected;
}

/** The first position from `start` on where `test` holds, for a test that stays true once it is. */
function firstIndex(index: readonly IndexEntry[], start: number, test: (entry: IndexEntry) => boolean): number {
  let low = start;
  let high = index.length;
  while (low < high) {
    const middle = (low + high) >>> 1;
    if (test(index[middle]!)) {high = middle;} else {low = middle + 1;}
  }
  return low;
}

function compareRows(a: Uint8Array, b: Uint8Array): number {
  return compareBytes(a, 0, a.length, b, 0, b.length);
}

function startsWith(row: Uint8Array, prefix: Uint8Array): boolean {
  return row.length >= prefix.length && compareBytes(row, 0, prefix.length, prefix, 0, prefix.length) === 0;
}

async function readExactly(source: HFileSource, start: number, end: number): Promise<Uint8Array> {
  const bytes = await source.read(start, end);
  if (bytes.length !== end - start) {
    throw corrupt(`Reading an HFile at ${start} gave ${bytes.length} bytes instead of ${end - start}`);
  }
  return bytes;
}

/** Turns reads past the end of a DataView into `CORRUPT_DATA`. */
function checkBounds<T>(read: () => T): T {
  try {
    return read();
  } catch (error) {
    throw error instanceof RangeError ? corrupt('An HFile block ends too early', error) : error;
  }
}

function hasMagic(bytes: Uint8Array, start: number, magic: string): boolean {
  for (let index = 0; index < magic.length; index++) {
    if (bytes[start + index] !== magic.charCodeAt(index)) {return false;}
  }
  return true;
}

function readInt32(bytes: Uint8Array, offset: number): number {
  return (bytes[offset]! << 24) | (bytes[offset + 1]! << 16) | (bytes[offset + 2]! << 8) | bytes[offset + 3]!;
}

function readInt64(view: DataView, offset: number): number {
  return view.getInt32(offset) * 2 ** 32 + view.getUint32(offset + 4);
}

/** Hadoop's variable-length integer: one byte from -112 to 127, or a byte with sign and length before the number. */
function readHadoopVarint(view: DataView, offset: number): { readonly value: number; readonly end: number } {
  const first = view.getInt8(offset);
  if (first >= -112) {return { value: first, end: offset + 1 };}
  if (first < -120) {return { value: -1, end: offset + 1 };}
  const end = offset - 111 - first;
  let value = 0;
  for (let index = offset + 1; index < end; index++) {value = value * 256 + view.getUint8(index);}
  return { value, end };
}

/** Reads a Protocol Buffers varint. Numbers of 2^53 and more lose their last digits. */
function readVarint(bytes: Uint8Array, offset: number): { readonly value: number; readonly end: number } {
  let value = 0;
  for (let index = 0; index < 10; index++) {
    const byte = bytes[offset + index];
    if (byte === undefined) {break;}
    value += (byte & 0x7f) * 2 ** (index * 7);
    if (byte < 0x80) {return { value, end: offset + index + 1 };}
  }
  throw corrupt('A Protocol Buffers number is truncated');
}

function readDelimitedMessage(bytes: Uint8Array, offset: number): Generator<MessageField> {
  const { value: length, end } = readVarint(bytes, offset);
  if (end + length > bytes.length) {throw corrupt('A Protocol Buffers message is truncated');}
  return readMessage(bytes.subarray(end, end + length));
}

interface MessageField {
  readonly field: number;
  readonly value: number | Uint8Array;
}

function* readMessage(bytes: Uint8Array): Generator<MessageField> {
  let offset = 0;
  while (offset < bytes.length) {
    const tag = readVarint(bytes, offset);
    const field = Math.floor(tag.value / 8);
    const number = readVarint(bytes, tag.end);
    offset = number.end;
    if (tag.value % 8 === 0) {
      yield { field, value: number.value };
    } else if (tag.value % 8 === 2) {
      const start = offset;
      offset += number.value;
      if (offset > bytes.length) {throw corrupt('A Protocol Buffers field is truncated');}
      yield { field, value: bytes.subarray(start, offset) };
    } else {
      throw corrupt(`Unexpected Protocol Buffers field ${field}`);
    }
  }
}

let crc32cCache: Int32Array | undefined;
let crc32Cache: Int32Array | undefined;

function crc32cTable(): Int32Array {
  return crc32cCache ??= checksumTable(0x82f63b78);
}

function crc32Table(): Int32Array {
  return crc32Cache ??= checksumTable(0xedb88320);
}

function checksumTable(polynomial: number): Int32Array {
  return Int32Array.from({ length: 256 }, (_, index) => {
    let value = index;
    for (let bit = 0; bit < 8; bit++) {value = (value & 1) !== 0 ? (value >>> 1) ^ polynomial : value >>> 1;}
    return value;
  });
}

function checksum(table: Int32Array, bytes: Uint8Array, start: number, end: number): number {
  let value = -1;
  for (let index = start; index < end; index++) {value = table[(value ^ bytes[index]!) & 0xff]! ^ (value >>> 8);}
  return ~value;
}

/**
 * Writes an HFile the way Hudi's Java writer does. Entries must be sorted as {@link compareUtf8} sorts their keys;
 * equal keys may follow each other. File info that the writer computes itself, such as `hfile.LASTKEY`, is ignored.
 */
export async function writeHFile(entries: Iterable<HFileEntry>, options: HFileWriteOptions = {}): Promise<Uint8Array> {
  const { compression = 'gzip', blockSize = 1024 * 1024, createdAt = Date.now() } = options;
  if (compression !== 'none' && compression !== 'gzip') {
    throw invalid(`HFiles cannot be written with ${String(compression)} compression`);
  }
  if (!Number.isInteger(blockSize) || blockSize < 1) {throw invalid(`Invalid HFile block size ${blockSize}`);}
  const codec = compression === 'gzip' ? codecGzip : codecNone;
  const file = new BlockWriter(codec);
  let index: IndexEntry[] = [];
  const block = new ByteBuilder();
  let firstRow = new Uint8Array();
  let row = new Uint8Array(1024);
  let previousRow = new Uint8Array(1024);
  let previousLength = 0;
  let count = 0;
  let keyBytes = 0;
  let valueBytes = 0;
  const flush = async (): Promise<void> => {
    if (block.length === 0) {return;}
    index.push(...await file.addDataBlock(firstRow, block.toBytes()));
    block.clear();
  };

  for (const { key, value } of entries) {
    if (key.length * 3 > row.length) {row = new Uint8Array(key.length * 6);}
    const length = writeUtf8(key, row, 0);
    if (length > maxRowLength) {throw invalid(`An HFile key cannot have ${length} bytes`);}
    const order = count === 0 ? 1 : compareBytes(row, 0, length, previousRow, 0, previousLength);
    if (order < 0) {
      throw invalid(`HFile keys must be sorted by their UTF-8 bytes: ${JSON.stringify(key)} comes too late`);
    }
    if (order > 0 && block.length + length + value.length + entryOverhead > blockSize) {await flush();}
    if (block.length === 0) {firstRow = row.slice(0, length);}
    block.reserve(length + value.length + entryOverhead);
    block.int32(2 + length + keySuffixSize);
    block.int32(value.length);
    block.key(row, length);
    block.bytes(value);
    block.uint8(0);
    count++;
    keyBytes += length;
    valueBytes += value.length;
    [row, previousRow] = [previousRow, row];
    previousLength = length;
  }
  await flush();
  index.push(...await file.finishDataBlocks());
  const { firstDataOffset, lastDataOffset } = file;

  let levels = 1;
  for (; rootIndexSize(index) > maxIndexBlockSize; levels++) {
    index = await writeIndexLevel(file, index, levels === 1 ? 'IDXLEAF2' : 'IDXINTE2');
  }
  const metaIndex = new ByteBuilder();
  const metaBlocks = inJavaOrder(options.metaBlocks ?? new Map<string, Uint8Array>());
  for (const [name, contents] of metaBlocks) {
    const { offset, size } = await file.addBlock('METABLKc', contents);
    const key = encodeUtf8(name);
    metaIndex.int64(offset);
    metaIndex.int32(size);
    metaIndex.hadoopVarint(key.length);
    metaIndex.bytes(key);
  }

  const lastKey = previousLength === 0 ? new Uint8Array() : lengthPrefixed(previousRow, previousLength);
  const { offset: loadOnOpenOffset } = await file.addBlock('IDXROOT2', rootIndex(index));
  await file.addBlock('IDXROOT2', metaIndex.toBytes());
  const { offset: fileInfoOffset } = await file.addBlock('FILEINF2', fileInfoBlock(new Map([
    [infoMaxTimestamp, int64Bytes(0)],
    ...[...options.fileInfo ?? []].filter(([name]) => !reservedInfo.has(name)),
    // Without records Java writes an empty last key. Its reader does not need it, and HBase fails on it.
    ...count === 0 ? [] : [[infoLastKey, lastKey] as const],
    [infoAverageKeyLength, int32Bytes(count === 0 ? 0 : Math.floor(keyBytes / count))],
    [infoCreatedAt, int64Bytes(createdAt)],
    [infoAverageValueLength, int32Bytes(count === 0 ? 0 : Math.floor(valueBytes / count))],
    [infoKeyValueVersion, int32Bytes(1)],
  ])));

  const trailer = new ByteBuilder();
  // Java stores the size of the records here, although the field is meant for the size of the index.
  const recordBytes = keyBytes + valueBytes + count * entryOverhead;
  for (const [field, value] of [
    [1, fileInfoOffset], [2, loadOnOpenOffset], [3, recordBytes], [5, index.length], [6, metaBlocks.length],
    [7, count], [8, levels], [9, firstDataOffset], [10, lastDataOffset],
  ] as const) {
    trailer.varint(field * 8);
    trailer.varint(value);
  }
  trailer.field(11, encodeUtf8(comparatorName));
  trailer.varint(12 * 8);
  trailer.varint(codec);
  return file.finish(trailer.toBytes());
}

/** Lays out blocks one after the other. Data blocks are compressed side by side where the platform can do that. */
class BlockWriter {
  readonly #codec: number;
  readonly #parts: Uint8Array[] = [];
  readonly #lastOffsets = new Map<BlockType, number>();
  readonly #pending: { readonly key: Uint8Array; readonly size: number; readonly stored: Promise<Uint8Array> }[] = [];
  #offset = 0;
  /** Offset of the first data block, or -1 as in Java. */
  firstDataOffset = -1;
  lastDataOffset = 0;

  constructor(codec: number) {
    this.#codec = codec;
  }

  /** Queues a data block, and returns the index entries of the blocks that are written by now. */
  async addDataBlock(key: Uint8Array, contents: Uint8Array): Promise<IndexEntry[]> {
    const stored = this.#compress(contents);
    stored.catch(() => undefined);
    this.#pending.push({ key, size: contents.length, stored });
    return this.#pending.length < 8 ? [] : [await this.#writePending()];
  }

  async finishDataBlocks(): Promise<IndexEntry[]> {
    const entries: IndexEntry[] = [];
    while (this.#pending.length > 0) {entries.push(await this.#writePending());}
    return entries;
  }

  async #writePending(): Promise<IndexEntry> {
    const { key, size: plainSize, stored } = this.#pending.shift()!;
    const { offset, size } = this.#write('DATABLK*', await stored, plainSize, this.#lastOffsets.get('DATABLK*') ?? -1);
    if (this.firstDataOffset < 0) {this.firstDataOffset = offset;}
    this.lastDataOffset = offset;
    return { key, offset, size };
  }

  async addBlock(type: BlockType, contents: Uint8Array): Promise<{ readonly offset: number; readonly size: number }> {
    const isIndexLevel = type === 'IDXLEAF2' || type === 'IDXINTE2';
    const previous = isIndexLevel ? this.#lastOffsets.get(type) ?? -1 : -1;
    return this.#write(type, await this.#compress(contents), contents.length, previous);
  }

  #write(
    type: BlockType, stored: Uint8Array, plainSize: number, previousOffset: number,
  ): { readonly offset: number; readonly size: number } {
    const dataEnd = headerSize + stored.length;
    // The space for checksums stays empty. Java writes files without them.
    const checksums = new Uint8Array(Math.ceil(dataEnd / bytesPerChecksum) * 4);
    const header = new ByteBuilder();
    header.bytes(encodeUtf8(type));
    header.int32(stored.length + checksums.length);
    header.int32(plainSize);
    header.int64(previousOffset);
    header.uint8(0);
    header.int32(bytesPerChecksum);
    header.int32(dataEnd);
    this.#parts.push(header.toBytes(), stored, checksums);
    const offset = this.#offset;
    this.#offset += dataEnd + checksums.length;
    this.#lastOffsets.set(type, offset);
    return { offset, size: dataEnd + checksums.length };
  }

  /** Small blocks are cheaper to compress at once than through a stream. */
  async #compress(contents: Uint8Array): Promise<Uint8Array> {
    if (this.#codec === codecNone) {return contents;}
    if (contents.length < 64 * 1024 || typeof CompressionStream !== 'function') {return gzip(contents);}
    const stream = new Blob([contents as Uint8Array<ArrayBuffer>]).stream().pipeThrough(new CompressionStream('gzip'));
    return new Uint8Array(await new Response(stream).arrayBuffer());
  }

  finish(trailer: Uint8Array): Uint8Array {
    const file = new Uint8Array(this.#offset + trailerSize);
    let offset = 0;
    for (const part of this.#parts) {
      file.set(part, offset);
      offset += part.length;
    }
    const start = new ByteBuilder();
    start.bytes(encodeUtf8('TRABLK"$'));
    start.varint(trailer.length);
    start.bytes(trailer);
    file.set(start.toBytes(), offset);
    file[file.length - 1] = 3;
    return file;
  }
}

function gzip(contents: Uint8Array): Uint8Array {
  const settings = { 'write.parquet.compression-codec': 'gzip' };
  return parquetWriteCompression.parquetWriteCompression(settings, false).file.compressors!.GZIP!(contents);
}

/** Grows as bytes are appended. Numbers are big-endian. */
class ByteBuilder {
  #buffer = new Uint8Array(256);
  #view = new DataView(this.#buffer.buffer);
  length = 0;

  reserve(size: number): void {
    if (this.length + size <= this.#buffer.length) {return;}
    const larger = new Uint8Array(Math.max(this.#buffer.length * 2, this.length + size));
    larger.set(this.#buffer.subarray(0, this.length));
    this.#buffer = larger;
    this.#view = new DataView(larger.buffer);
  }

  uint8(value: number): void {
    this.reserve(1);
    this.#buffer[this.length++] = value;
  }

  int32(value: number): void {
    this.reserve(4);
    this.#view.setInt32(this.length, value);
    this.length += 4;
  }

  int64(value: number): void {
    this.int32(Math.floor(value / 2 ** 32));
    this.int32(value >>> 0);
  }

  bytes(value: Uint8Array): void {
    this.reserve(value.length);
    this.#buffer.set(value, this.length);
    this.length += value.length;
  }

  /** An HBase key: the length of the row, the row, no column family, the latest timestamp, and the type "put". */
  key(row: Uint8Array, length = row.length): void {
    this.reserve(2 + length + keySuffixSize);
    this.#view.setInt16(this.length, length);
    this.#buffer.set(length === row.length ? row : row.subarray(0, length), this.length + 2);
    this.#buffer.set(keySuffix, this.length + 2 + length);
    this.length += 2 + length + keySuffixSize;
  }

  /** A Protocol Buffers varint. Negative numbers take ten bytes. */
  varint(value: number): void {
    if (value < 0) {
      const wide = BigInt.asUintN(64, BigInt(value));
      for (let shift = 0n; shift < 63n; shift += 7n) {this.uint8(Number((wide >> shift) & 0x7fn) | 0x80);}
      this.uint8(1);
      return;
    }
    let left = value;
    for (; left > 0x7f; left = Math.floor(left / 128)) {this.uint8((left % 128) | 0x80);}
    this.uint8(left);
  }

  /** A Protocol Buffers field of bytes. */
  field(number: number, value: Uint8Array): void {
    this.varint(number * 8 + 2);
    this.varint(value.length);
    this.bytes(value);
  }

  /** Hadoop's variable-length integer, for numbers from zero on. */
  hadoopVarint(value: number): void {
    if (value > 127) {
      const size = Math.ceil((32 - Math.clz32(value)) / 8);
      this.uint8(-112 - size);
      for (let index = size - 1; index > 0; index--) {this.uint8((value >>> (index * 8)) & 0xff);}
    }
    this.uint8(value & 0xff);
  }

  clear(): void {
    this.length = 0;
  }

  toBytes(): Uint8Array {
    return this.#buffer.slice(0, this.length);
  }
}

const keySuffix = Uint8Array.of(0, 0x7f, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 4);

function rootIndexSize(entries: readonly IndexEntry[]): number {
  return entries.reduce((size, { key }) => size + 12 + (key.length < 116 ? 1 : 3) + 12 + key.length, 0);
}

function rootIndex(entries: readonly IndexEntry[]): Uint8Array {
  const block = new ByteBuilder();
  for (const { key, offset, size } of entries) {
    block.int64(offset);
    block.int32(size);
    block.hadoopVarint(2 + key.length + keySuffixSize);
    block.key(key);
  }
  return block.toBytes();
}

/** Writes index blocks over `entries` and returns the index of those blocks. */
async function writeIndexLevel(
  file: BlockWriter, entries: readonly IndexEntry[], type: 'IDXLEAF2' | 'IDXINTE2',
): Promise<IndexEntry[]> {
  const level: IndexEntry[] = [];
  for (let start = 0; start < entries.length;) {
    const contents = new ByteBuilder();
    const offsets = new ByteBuilder();
    let end = start;
    for (; end < entries.length && contents.length + offsets.length < maxIndexBlockSize; end++) {
      const { key, offset, size } = entries[end]!;
      offsets.int32(contents.length);
      contents.int64(offset);
      contents.int32(size);
      contents.key(key);
    }
    offsets.int32(contents.length);
    const block = new ByteBuilder();
    block.int32(end - start);
    block.bytes(offsets.toBytes());
    block.bytes(contents.toBytes());
    level.push({ key: entries[start]!.key, ...await file.addBlock(type, block.toBytes()) });
    start = end;
  }
  return level;
}

function fileInfoBlock(info: ReadonlyMap<string, Uint8Array>): Uint8Array {
  const message = new ByteBuilder();
  for (const [name, value] of inJavaOrder(info)) {
    const pair = new ByteBuilder();
    pair.field(1, encodeUtf8(name));
    pair.field(2, value);
    message.field(1, pair.toBytes());
  }
  const block = new ByteBuilder();
  block.bytes(encodeUtf8('PBUF'));
  block.varint(message.length);
  block.bytes(message.toBytes());
  return block.toBytes();
}

/** The order in which Java's `HashMap` returns the entries, so that files come out identical to Java's. */
function inJavaOrder<T>(map: ReadonlyMap<string, T>): (readonly [string, T])[] {
  let buckets = 16;
  while (map.size > buckets * 0.75) {buckets *= 2;}
  const bucketOf = (name: string): number => {
    let hash = 0;
    for (let index = 0; index < name.length; index++) {hash = (Math.imul(hash, 31) + name.charCodeAt(index)) | 0;}
    return (hash ^ (hash >>> 16)) & (buckets - 1);
  };
  return [...map].map((entry) => ({ entry, bucket: bucketOf(entry[0]) }))
    .sort((a, b) => a.bucket - b.bucket).map(({ entry }) => entry);
}

function lengthPrefixed(row: Uint8Array, length: number): Uint8Array {
  const bytes = new Uint8Array(2 + length);
  new DataView(bytes.buffer).setInt16(0, length);
  bytes.set(row.subarray(0, length), 2);
  return bytes;
}

function int32Bytes(value: number): Uint8Array {
  const bytes = new Uint8Array(4);
  new DataView(bytes.buffer).setInt32(0, value);
  return bytes;
}

function int64Bytes(value: number): Uint8Array {
  const builder = new ByteBuilder();
  builder.int64(value);
  return builder.toBytes();
}
