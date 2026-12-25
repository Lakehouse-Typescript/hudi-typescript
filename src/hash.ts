import { encodeUtf8 } from './text.js';

/** @internal Java's `String.hashCode`. */
export function javaHash(text: string): number {
  let hash = 0;
  for (let index = 0; index < text.length; index++) {hash = Math.imul(hash, 31) + text.charCodeAt(index) | 0;}
  return hash;
}

/** @internal The file group of a metadata partition that holds a key. */
export function shardOf(key: string, shards: number): number {
  // Java's Math.abs leaves the smallest int negative, which is why the remainder may be too.
  return shards <= 1 ? 0 : Math.abs((Math.abs(javaHash(key)) | 0) % shards);
}

const mask = (1n << 64n) - 1n;
const prime1 = 0x9e3779b185ebca87n;
const prime2 = 0xc2b2ae3d27d4eb4fn;
const prime3 = 0x165667b19e3779f9n;
const prime4 = 0x85ebca77c2b2ae63n;
const prime5 = 0x27d4eb2f165667c5n;

function rotate(value: bigint, bits: bigint): bigint {
  return (value << bits | value >> 64n - bits) & mask;
}

function round(lane: bigint, input: bigint): bigint {
  return rotate(lane + input * prime2 & mask, 31n) * prime1 & mask;
}

/** @internal */
export function xxHash64(bytes: Uint8Array, seed: bigint): bigint {
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.length);
  const { length } = bytes;
  let offset = 0;
  let hash = seed + prime5 & mask;
  if (length >= 32) {
    const lanes = [seed + prime1 + prime2 & mask, seed + prime2 & mask, seed & mask, seed - prime1 & mask] as const;
    let [first, second, third, fourth]: [bigint, bigint, bigint, bigint] = [...lanes];
    for (; offset + 32 <= length; offset += 32) {
      first = round(first, view.getBigUint64(offset, true));
      second = round(second, view.getBigUint64(offset + 8, true));
      third = round(third, view.getBigUint64(offset + 16, true));
      fourth = round(fourth, view.getBigUint64(offset + 24, true));
    }
    hash = rotate(first, 1n) + rotate(second, 7n) + rotate(third, 12n) + rotate(fourth, 18n) & mask;
    for (const lane of [first, second, third, fourth]) {hash = (hash ^ round(0n, lane)) * prime1 + prime4 & mask;}
  }
  hash = hash + BigInt(length) & mask;
  for (; offset + 8 <= length; offset += 8) {
    hash = rotate(hash ^ round(0n, view.getBigUint64(offset, true)), 27n) * prime1 + prime4 & mask;
  }
  if (offset + 4 <= length) {
    hash = rotate(hash ^ BigInt(view.getUint32(offset, true)) * prime1 & mask, 23n) * prime2 + prime3 & mask;
    offset += 4;
  }
  for (; offset < length; offset++) {hash = rotate(hash ^ BigInt(bytes[offset] as number) * prime5 & mask, 11n) * prime1 & mask;}
  hash = (hash ^ hash >> 33n) * prime2 & mask;
  hash = (hash ^ hash >> 29n) * prime3 & mask;
  return hash ^ hash >> 32n;
}

/** Java widens the int 0xdabadaba to a long, which makes it negative. */
const indexSeed = BigInt.asUintN(64, BigInt(0xdabadaba | 0));

/** @internal The 64-bit hash that index keys use for columns and partitions. */
export function indexHash(text: string): Uint8Array {
  const bytes = new Uint8Array(8);
  new DataView(bytes.buffer).setBigUint64(0, xxHash64(encodeUtf8(text), indexSeed));
  return bytes;
}

const shifts = [7, 12, 17, 22, 5, 9, 14, 20, 4, 11, 16, 23, 6, 10, 15, 21] as const;
const sines = Int32Array.from({ length: 64 }, (_, index) => Math.floor(Math.abs(Math.sin(index + 1)) * 2 ** 32) | 0);

/** @internal The hash that index keys use for file names. */
export function md5(bytes: Uint8Array): Uint8Array {
  const padded = new Uint8Array(Math.ceil((bytes.length + 9) / 64) * 64);
  padded.set(bytes);
  padded[bytes.length] = 0x80;
  const view = new DataView(padded.buffer);
  view.setUint32(padded.length - 8, bytes.length * 8 >>> 0, true);
  view.setUint32(padded.length - 4, Math.floor(bytes.length / 2 ** 29), true);
  const state = Int32Array.of(0x67452301, 0xefcdab89, 0x98badcfe, 0x10325476);
  for (let block = 0; block < padded.length; block += 64) {
    let [a, b, c, d] = state as unknown as [number, number, number, number];
    for (let step = 0; step < 64; step++) {
      const group = step >> 4;
      let mixed: number;
      let word: number;
      if (group === 0) {mixed = b & c | ~b & d; word = step;}
      else if (group === 1) {mixed = d & b | ~d & c; word = 5 * step + 1 & 15;}
      else if (group === 2) {mixed = b ^ c ^ d; word = 3 * step + 5 & 15;}
      else {mixed = c ^ (b | ~d); word = 7 * step & 15;}
      const sum = a + mixed + (sines[step] as number) + view.getInt32(block + word * 4, true) | 0;
      const shift = shifts[group * 4 + (step & 3)] as number;
      a = d;
      d = c;
      c = b;
      b = b + (sum << shift | sum >>> 32 - shift) | 0;
    }
    state[0] = (state[0] as number) + a;
    state[1] = (state[1] as number) + b;
    state[2] = (state[2] as number) + c;
    state[3] = (state[3] as number) + d;
  }
  const digest = new Uint8Array(16);
  const output = new DataView(digest.buffer);
  for (const [index, value] of state.entries()) {output.setInt32(index * 4, value, true);}
  return digest;
}
