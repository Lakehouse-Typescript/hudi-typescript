import { compareUtf8 } from './bytes.js';

const bitsPerKey = 16;

/** Rows mostly differ in the end of their key, for example in a counter. */
function hash(key: string): number {
  const { length } = key;
  let result = length;
  for (let at = length > 8 ? length - 8 : 0; at < length; at++) {result = Math.imul(result, 0x01000193) ^ key.charCodeAt(at);}
  return Math.imul(result ^ result >>> 15, 0x2c1b3c6d) >>> 8;
}

/**
 * @internal Finds the few keys of a file that a write is about. A small filter turns away most of the others, which costs far less than a
 * lookup by their text.
 */
export class KeyLookup<Value> {
  private readonly bits: Uint32Array;
  private readonly mask: number;
  private sorted: readonly string[] | undefined;

  constructor(readonly entries: ReadonlyMap<string, Value>) {
    const size = 2 ** Math.min(24, Math.max(10, Math.ceil(Math.log2(entries.size * bitsPerKey + 1))));
    this.bits = new Uint32Array(size / 32);
    this.mask = size - 1;
    for (const key of entries.keys()) {
      const bit = hash(key) & this.mask;
      this.bits[bit >>> 5] = (this.bits[bit >>> 5] as number) | 1 << (bit & 31);
    }
  }

  get(key: string): Value | undefined {
    const bit = hash(key) & this.mask;
    return ((this.bits[bit >>> 5] as number) >>> (bit & 31) & 1) === 1 ? this.entries.get(key) : undefined;
  }

  /** Whether one of the keys is in a range, both ends included. */
  overlaps(first: string, last: string): boolean {
    this.sorted ??= [...this.entries.keys()].sort(compareUtf8);
    const next = this.sorted[lowerBound(this.sorted, first)];
    return next !== undefined && compareUtf8(next, last) <= 0;
  }
}

/** Where a value is in a sorted list, or where it would be. */
function lowerBound(sorted: readonly string[], value: string): number {
  let [low, high] = [0, sorted.length];
  while (low < high) {
    const middle = (low + high) >> 1;
    if (compareUtf8(sorted[middle] as string, value) < 0) {low = middle + 1;} else {high = middle;}
  }
  return low;
}
