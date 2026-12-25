import { decodeBase64, encodeBase64, writeUtf8 } from './bytes.js';
import { corrupt, invalid, UnsupportedHudiFeatureError } from './errors.js';

/** Parquet footer key of the serialized filter. */
export const BLOOM_FILTER_FOOTER_KEY = 'org.apache.hudi.bloomfilter';
/** Footer key of the serialized filter in files written before Hudi moved to Apache. */
export const OLD_BLOOM_FILTER_FOOTER_KEY = 'com.uber.hoodie.bloomfilter';
/** Footer key of the filter's type. Writers leave it out for `SIMPLE`. */
export const BLOOM_FILTER_TYPE_FOOTER_KEY = 'hoodie_bloom_filter_type_code';
/** Footer key of the smallest record key in the file. */
export const MIN_RECORD_KEY_FOOTER_KEY = 'hoodie_min_record_key';
/** Footer key of the largest record key in the file. */
export const MAX_RECORD_KEY_FOOTER_KEY = 'hoodie_max_record_key';

/** `SIMPLE` has a fixed size. `DYNAMIC_V0` adds rows of the initial size until it holds its maximum of keys. */
export type BloomFilterType = 'SIMPLE' | 'DYNAMIC_V0';

const enum HashType {
  Jenkins = 0,
  Murmur = 1,
}

const formatVersion = -1;
const headerSize = 13;
/** More than the smallest error rate a double can express asks for. */
const maxHashes = 2048;
const maxInt = 0x7fffffff;

/** The bits that one key selects. Each hash seeds the next, so they are computed in order and only as far as needed. */
class KeyHasher {
  readonly positions: Int32Array;
  #buffer = new Uint8Array(1024);
  #words = new Int32Array(256);
  #length = 0;
  #known = 0;
  #last = 0;

  constructor(readonly hashType: HashType, readonly hashes: number, readonly bits: number) {
    this.positions = new Int32Array(hashes);
  }

  setKey(key: string): void {
    if (key.length * 3 > this.#buffer.length) {
      this.#buffer = new Uint8Array(key.length * 6);
      this.#words = new Int32Array(key.length * 2);
    }
    this.#length = writeUtf8(key, this.#buffer, 0);
    this.#known = 0;
    this.#last = 0;
    if (this.hashType === HashType.Murmur) {mixMurmurWords(this.#buffer, this.#length, this.#words);}
  }

  /** Fills `positions` up to, but not including, `count`. */
  compute(count: number): void {
    const positions = this.positions;
    const bits = this.bits;
    const buffer = this.#buffer;
    const length = this.#length;
    let hash = this.#last;
    if (this.hashType === HashType.Murmur) {
      const words = this.#words;
      const tail = murmurTail(buffer, length);
      for (let index = this.#known; index < count; index++) {
        hash = murmurHash(words, length, tail, hash);
        positions[index] = Math.abs(hash % bits);
      }
    } else {
      for (let index = this.#known; index < count; index++) {
        hash = jenkinsHash(buffer, length, hash);
        positions[index] = Math.abs(hash % bits);
      }
    }
    this.#last = hash;
    this.#known = count;
  }

  /** Whether every bit of the key is set. Most missing keys fail within the first few hashes. */
  isIn(row: Uint8Array): boolean {
    const { positions, hashes } = this;
    for (let index = 0; index < hashes; index++) {
      if (index === this.#known) {this.compute(Math.min(hashes, index + 4));}
      const position = positions[index]!;
      if ((row[position >> 3]! & (1 << (position & 7))) === 0) {return false;}
    }
    return true;
  }
}

/**
 * The Bloom filter of record keys that Hudi keeps in Parquet footers and in the metadata table. Its serialized form is
 * identical to that of Java's `SimpleBloomFilter` and `HoodieDynamicBoundedBloomFilter`.
 */
export class BloomFilter {
  readonly type: BloomFilterType;
  readonly #hasher: KeyHasher;
  readonly #rows: Uint8Array[];
  /** Keys per row before a dynamic filter grows. */
  readonly #rowCapacity: number;
  readonly #maxEntries: number;
  /** Keys added to the row being filled. */
  #rowEntries: number;
  /** The next row to add to, once a dynamic filter is as large as it may get. */
  #nextFullRow: number | undefined;

  /** @internal Use {@link createBloomFilter} or {@link parseBloomFilter}. */
  constructor(
    type: BloomFilterType, hasher: KeyHasher, rows: Uint8Array[], rowCapacity = 0, maxEntries = 0, rowEntries = 0,
  ) {
    this.type = type;
    this.#hasher = hasher;
    this.#rows = rows;
    this.#rowCapacity = rowCapacity;
    this.#maxEntries = maxEntries;
    this.#rowEntries = rowEntries;
  }

  add(key: string): void {
    if (key === '') {throw invalid('A Bloom filter cannot hold an empty key');}
    const hasher = this.#hasher;
    const row = this.type === 'SIMPLE' ? this.#rows[0]! : this.#activeRow();
    const { hashes, positions } = hasher;
    hasher.setKey(key);
    hasher.compute(hashes);
    for (let index = 0; index < hashes; index++) {
      const position = positions[index]!;
      row[position >> 3]! |= 1 << (position & 7);
    }
  }

  /** False only when the key was never added. */
  mightContain(key: string): boolean {
    if (key === '') {return true;}
    this.#hasher.setKey(key);
    return this.#rows.some((row) => this.#hasher.isIn(row));
  }

  /** The Base64 text that Hudi stores. */
  serialize(): string {
    const rowSize = headerSize + byteLength(this.#hasher.bits);
    const dynamic = this.type === 'DYNAMIC_V0';
    const bytes = new Uint8Array((dynamic ? headerSize + 12 : 0) + this.#rows.length * rowSize);
    const view = new DataView(bytes.buffer);
    let offset = 0;
    if (dynamic) {
      this.#writeHeader(view, 0);
      view.setInt32(headerSize, this.#rowCapacity);
      view.setInt32(headerSize + 4, this.#rowEntries);
      view.setInt32(headerSize + 8, this.#rows.length);
      offset = headerSize + 12;
    }
    for (const row of this.#rows) {
      this.#writeHeader(view, offset);
      bytes.set(row, offset + headerSize);
      offset += rowSize;
    }
    return encodeBase64(bytes);
  }

  #writeHeader(view: DataView, offset: number): void {
    view.setInt32(offset, formatVersion);
    view.setInt32(offset + 4, this.#hasher.hashes);
    view.setInt8(offset + 8, this.#hasher.hashType);
    view.setInt32(offset + 9, this.#hasher.bits);
  }

  /** Picks the row that Java would pick. Once the filter is full, keys go round its rows. */
  #activeRow(): Uint8Array {
    const rows = this.#rows;
    if (this.#nextFullRow !== undefined) {
      this.#rowEntries = (this.#rowEntries + 1) | 0;
      return rows[this.#nextFullRow++ % rows.length]!;
    }
    if (this.#rowEntries >= this.#rowCapacity) {
      if (Math.imul(rows.length, this.#rowCapacity) >= this.#maxEntries) {
        this.#nextFullRow = 0;
        this.#rowEntries++;
        return rows[0]!;
      }
      rows.push(new Uint8Array(byteLength(this.#hasher.bits)));
      this.#rowEntries = 0;
    }
    this.#rowEntries++;
    return rows.at(-1)!;
  }
}

/**
 * Creates an empty filter, sized as Hudi sizes it: `numEntries` keys, or keys per row of a dynamic filter, give at most
 * `errorRate` false positives. A dynamic filter stops growing at `maxNumberOfEntries` keys.
 */
export function createBloomFilter(
  numEntries: number, errorRate: number, maxNumberOfEntries: number, type: BloomFilterType = 'DYNAMIC_V0',
): BloomFilter {
  if (!Number.isInteger(numEntries) || numEntries < 1 || numEntries > maxInt) {
    throw invalid(`A Bloom filter needs a positive number of entries, not ${numEntries}`);
  }
  if (!(errorRate > 0 && errorRate < 1)) {
    throw invalid(`The error rate of a Bloom filter must be between 0 and 1, not ${errorRate}`);
  }
  if (type === 'DYNAMIC_V0' && !(Number.isInteger(maxNumberOfEntries) && maxNumberOfEntries <= maxInt)) {
    throw invalid(`A Bloom filter needs a whole maximum number of entries, not ${maxNumberOfEntries}`);
  }
  const bits = Math.min(maxInt, Math.ceil(numEntries * (-Math.log(errorRate) / (Math.LN2 * Math.LN2))));
  const hashes = Math.ceil(Math.LN2 * bits / numEntries);
  const hasher = new KeyHasher(HashType.Murmur, hashes, bits);
  const row = new Uint8Array(byteLength(bits));
  return type === 'SIMPLE'
    ? new BloomFilter(type, hasher, [row])
    : new BloomFilter(checkType(type), hasher, [row], numEntries, maxNumberOfEntries);
}

/** Reads the text that Hudi stores. A footer without a type code holds a `SIMPLE` filter. */
export function parseBloomFilter(text: string, type: string = 'SIMPLE'): BloomFilter {
  const filterType = checkType(type.toUpperCase());
  const bytes = decodeBase64(text);
  const view = new DataView(bytes.buffer);
  if (filterType === 'SIMPLE') {
    const row = readRow(bytes, view, 0);
    if (row.end !== bytes.length) {throw corrupt('A Bloom filter has the wrong length');}
    return new BloomFilter(filterType, new KeyHasher(row.hashType, row.hashes, row.bits), [row.contents]);
  }
  const { bits, hashes, hashType, end } = readHeader(view, 0);
  if (end + 12 > bytes.length) {throw corrupt('A Bloom filter is truncated');}
  const rowCapacity = view.getInt32(end);
  const rowEntries = view.getInt32(end + 4);
  const count = view.getInt32(end + 8);
  if (count < 1 || rowCapacity < 0 || end + 12 + count * byteLength(bits) > bytes.length) {
    throw corrupt(`A Bloom filter cannot hold ${count} rows of ${bits} bits`);
  }
  const rows: Uint8Array[] = [];
  let offset = end + 12;
  for (let index = 0; index < count; index++) {
    const row = readRow(bytes, view, offset);
    if (row.bits !== bits || row.hashes !== hashes || row.hashType !== hashType) {
      throw corrupt('The rows of a Bloom filter disagree about its shape');
    }
    rows.push(row.contents);
    offset = row.end;
  }
  if (offset !== bytes.length) {throw corrupt('A Bloom filter has the wrong length');}
  return new BloomFilter(filterType, new KeyHasher(hashType, hashes, bits), rows, rowCapacity, 0, rowEntries);
}

function checkType(type: string): BloomFilterType {
  if (type !== 'SIMPLE' && type !== 'DYNAMIC_V0') {
    throw new UnsupportedHudiFeatureError(`Unknown Bloom filter type ${JSON.stringify(type)}`);
  }
  return type;
}

function byteLength(bits: number): number {
  return Math.ceil(bits / 8);
}

interface FilterHeader {
  readonly hashType: HashType;
  readonly hashes: number;
  readonly bits: number;
  readonly end: number;
}

function readHeader(view: DataView, start: number): FilterHeader {
  let offset = start;
  if (offset + 8 > view.byteLength) {throw corrupt('A Bloom filter is truncated');}
  const version = view.getInt32(offset);
  let hashes = version;
  let hashType = HashType.Jenkins;
  offset += 4;
  if (version === formatVersion) {
    if (offset + 9 > view.byteLength) {throw corrupt('A Bloom filter is truncated');}
    hashes = view.getInt32(offset);
    hashType = view.getInt8(offset + 4);
    offset += 5;
  } else if (version <= 0) {
    throw corrupt(`Unknown Bloom filter version ${version}`);
  }
  const bits = view.getInt32(offset);
  if (hashes < 1 || hashes > maxHashes || bits < 1 || (hashType !== HashType.Jenkins && hashType !== HashType.Murmur)) {
    throw corrupt(`A Bloom filter of ${bits} bits cannot use ${hashes} hashes of type ${hashType}`);
  }
  return { hashType, hashes, bits, end: offset + 4 };
}

function readRow(bytes: Uint8Array, view: DataView, start: number): FilterHeader & { readonly contents: Uint8Array } {
  const header = readHeader(view, start);
  const end = header.end + byteLength(header.bits);
  if (end > bytes.length) {throw corrupt('A Bloom filter is truncated');}
  const contents = bytes.slice(header.end, end);
  const usedBits = header.bits & 7;
  if (usedBits !== 0) {contents[contents.length - 1]! &= (1 << usedBits) - 1;}
  return { ...header, contents, end };
}

const murmurFactor = 0x5bd1e995;

/** The part of MurmurHash 2 that does not depend on the seed: one mixed word per four bytes. */
function mixMurmurWords(bytes: Uint8Array, length: number, words: Int32Array): void {
  for (let index = 0; index + 4 <= length; index += 4) {
    const word = Math.imul(
      bytes[index]! | (bytes[index + 1]! << 8) | (bytes[index + 2]! << 16) | (bytes[index + 3]! << 24), murmurFactor,
    );
    words[index >> 2] = Math.imul(word ^ (word >>> 24), murmurFactor);
  }
}

/** The bytes after the last full word. Java sign-extends each of them. */
function murmurTail(bytes: Uint8Array, length: number): number {
  const left = length & 3;
  let tail = 0;
  if (left === 3) {tail = ((bytes[length - 3]! << 24) >> 24) << 16;}
  if (left >= 2) {tail ^= ((bytes[length - 2]! << 24) >> 24) << 8;}
  if (left >= 1) {tail ^= (bytes[length - 1]! << 24) >> 24;}
  return tail;
}

/** Hadoop's port of MurmurHash 2. */
function murmurHash(words: Int32Array, length: number, tail: number, seed: number): number {
  let hash = seed ^ length;
  const count = length >> 2;
  for (let index = 0; index < count; index++) {hash = Math.imul(hash, murmurFactor) ^ words[index]!;}
  if ((length & 3) !== 0) {hash = Math.imul(hash ^ tail, murmurFactor);}
  hash = Math.imul(hash ^ (hash >>> 13), murmurFactor);
  return hash ^ (hash >>> 15);
}

function rotate(value: number, count: number): number {
  return (value << count) | (value >>> (32 - count));
}

/** Bob Jenkins's `lookup3`, which Hadoop used before MurmurHash. */
function jenkinsHash(bytes: Uint8Array, byteCount: number, seed: number): number {
  let length = byteCount;
  let offset = 0;
  let a = (0xdeadbeef + length + seed) | 0;
  let b = a;
  let c = a;
  const word = (start: number, count: number): number => {
    let value = 0;
    for (let index = 0; index < count; index++) {value |= bytes[start + index]! << (index * 8);}
    return value;
  };
  for (; length > 12; offset += 12, length -= 12) {
    a = (a + word(offset, 4)) | 0;
    b = (b + word(offset + 4, 4)) | 0;
    c = (c + word(offset + 8, 4)) | 0;
    a = ((a - c) | 0) ^ rotate(c, 4);
    c = (c + b) | 0;
    b = ((b - a) | 0) ^ rotate(a, 6);
    a = (a + c) | 0;
    c = ((c - b) | 0) ^ rotate(b, 8);
    b = (b + a) | 0;
    a = ((a - c) | 0) ^ rotate(c, 16);
    c = (c + b) | 0;
    b = ((b - a) | 0) ^ rotate(a, 19);
    a = (a + c) | 0;
    c = ((c - b) | 0) ^ rotate(b, 4);
    b = (b + a) | 0;
  }
  a = (a + word(offset, Math.min(4, length))) | 0;
  b = (b + word(offset + 4, Math.max(0, Math.min(4, length - 4)))) | 0;
  c = (c + word(offset + 8, Math.max(0, length - 8))) | 0;
  c = ((c ^ b) - rotate(b, 14)) | 0;
  a = ((a ^ c) - rotate(c, 11)) | 0;
  b = ((b ^ a) - rotate(a, 25)) | 0;
  c = ((c ^ b) - rotate(b, 16)) | 0;
  a = ((a ^ c) - rotate(c, 4)) | 0;
  b = ((b ^ a) - rotate(a, 14)) | 0;
  return ((c ^ b) - rotate(b, 24)) | 0;
}
