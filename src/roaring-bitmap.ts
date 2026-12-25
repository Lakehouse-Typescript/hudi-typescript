import { decodeBase64, encodeBase64 } from './bytes.js';
import { corrupt, invalid } from './errors.js';

const cookieWithRuns = 12347;
const cookieWithoutRuns = 12346;
/** Bitmaps with run containers store container offsets only from this many containers on. */
const minContainersForOffsets = 4;
const maxArraySize = 4096;
const bitmapSize = 8192;
const blockSize = 0x10000;
const wordRange = 0x1_0000_0000;

/** One block of 65,536 positions: a range of the input, and the form that stores it in the fewest bytes. */
interface Container {
  readonly key: number;
  readonly start: number;
  readonly end: number;
  readonly runs: number;
  readonly size: number;
  readonly form: 'array' | 'bitmap' | 'run';
}

/**
 * Encodes record positions as the `RECORD_POSITIONS` header of a log block: the Base64 text of a `Roaring64NavigableMap`
 * in its portable format, byte for byte as Java writes it. Positions must ascend; repeated ones are stored once.
 */
export function encodePositions(sortedPositions: ArrayLike<number>): string {
  const positions = distinct(sortedPositions);
  const bitmaps: { readonly high: number; readonly containers: Container[]; readonly size: number }[] = [];
  let total = 8;
  for (let start = 0; start < positions.length;) {
    const high = Math.floor(positions[start]! / wordRange);
    const containers: Container[] = [];
    while (start < positions.length && Math.floor(positions[start]! / wordRange) === high) {
      const container = planContainer(positions, start);
      containers.push(container);
      start = container.end;
    }
    const size = headerSize(containers) + containers.reduce((sum, container) => sum + container.size, 0);
    bitmaps.push({ high, containers, size });
    total += 4 + size;
  }
  const bytes = new Uint8Array(total);
  const view = new DataView(bytes.buffer);
  view.setUint32(0, bitmaps.length, true);
  let offset = 8;
  for (const { high, containers, size } of bitmaps) {
    view.setUint32(offset, high, true);
    writeBitmap(view, offset + 4, containers, positions);
    offset += 4 + size;
  }
  return encodeBase64(bytes);
}

/** Reads the `RECORD_POSITIONS` header of a log block. The positions ascend. */
export function decodePositions(base64: string): Float64Array {
  const bytes = decodeBase64(base64);
  const reader = new PositionReader(new DataView(bytes.buffer));
  try {
    return reader.read();
  } catch (error) {
    if (error instanceof RangeError) {throw corrupt('A bitmap of record positions is truncated', error);}
    throw error;
  }
}

function distinct(positions: ArrayLike<number>): ArrayLike<number> {
  let previous = -1;
  let repeated = false;
  for (let index = 0; index < positions.length; index++) {
    const position = positions[index]!;
    if (!Number.isSafeInteger(position) || position < 0) {throw invalid(`Invalid record position ${position}`);}
    if (position < previous) {throw invalid(`Record position ${position} comes after ${previous}`);}
    repeated ||= position === previous;
    previous = position;
  }
  return repeated ? Array.from(positions).filter((position, index, all) => position !== all[index - 1]) : positions;
}

function planContainer(positions: ArrayLike<number>, start: number): Container {
  const block = Math.floor(positions[start]! / blockSize);
  const limit = (block + 1) * blockSize;
  let end = start + 1;
  let runs = 1;
  for (; end < positions.length && positions[end]! < limit; end++) {
    if (positions[end]! !== positions[end - 1]! + 1) {runs++;}
  }
  const count = end - start;
  const plainSize = count > maxArraySize ? bitmapSize : count * 2;
  const runSize = 2 + runs * 4;
  const key = block % blockSize;
  return runSize < plainSize
    ? { key, start, end, runs, size: runSize, form: 'run' }
    : { key, start, end, runs, size: plainSize, form: count > maxArraySize ? 'bitmap' : 'array' };
}

function headerSize(containers: readonly Container[]): number {
  const count = containers.length;
  if (!containers.some(({ form }) => form === 'run')) {return 8 + count * 8;}
  return 4 + Math.ceil(count / 8) + count * (count < minContainersForOffsets ? 4 : 8);
}

function writeBitmap(
  view: DataView, start: number, containers: readonly Container[], positions: ArrayLike<number>,
): void {
  const count = containers.length;
  const hasRuns = containers.some(({ form }) => form === 'run');
  let offset = start;
  if (hasRuns) {
    view.setUint32(offset, cookieWithRuns | ((count - 1) << 16), true);
    offset += 4;
    containers.forEach(({ form }, index) => {
      if (form !== 'run') {return;}
      const flags = offset + (index >> 3);
      view.setUint8(flags, view.getUint8(flags) | (1 << (index & 7)));
    });
    offset += Math.ceil(count / 8);
  } else {
    view.setUint32(offset, cookieWithoutRuns, true);
    view.setUint32(offset + 4, count, true);
    offset += 8;
  }
  for (const container of containers) {
    view.setUint16(offset, container.key, true);
    view.setUint16(offset + 2, container.end - container.start - 1, true);
    offset += 4;
  }
  let contents = start + headerSize(containers);
  if (!hasRuns || count >= minContainersForOffsets) {
    for (const container of containers) {
      view.setUint32(offset, contents - start, true);
      offset += 4;
      contents += container.size;
    }
    contents = offset;
  }
  for (const container of containers) {
    writeContainer(view, contents, container, positions);
    contents += container.size;
  }
}

function writeContainer(
  view: DataView, start: number, { form, runs, start: first, end }: Container, positions: ArrayLike<number>,
): void {
  if (form === 'array') {
    for (let index = first; index < end; index++) {
      view.setUint16(start + (index - first) * 2, positions[index]! % blockSize, true);
    }
  } else if (form === 'bitmap') {
    for (let index = first; index < end; index++) {
      const low = positions[index]! % blockSize;
      const byte = start + (low >> 3);
      view.setUint8(byte, view.getUint8(byte) | (1 << (low & 7)));
    }
  } else {
    view.setUint16(start, runs, true);
    let offset = start + 2;
    for (let index = first; index < end;) {
      const runStart = index++;
      while (index < end && positions[index]! === positions[index - 1]! + 1) {index++;}
      view.setUint16(offset, positions[runStart]! % blockSize, true);
      view.setUint16(offset + 2, index - runStart - 1, true);
      offset += 4;
    }
  }
}

/** Reads the serialized form. Reading past the end throws a RangeError. */
class PositionReader {
  readonly #view: DataView;
  #offset = 0;
  #positions = new Float64Array(0);
  #count = 0;

  constructor(view: DataView) {
    this.#view = view;
  }

  read(): Float64Array {
    const bitmaps = this.#uint32() + this.#uint32() * wordRange;
    let previous = -1;
    for (let index = 0; index < bitmaps; index++) {
      const high = this.#uint32();
      if (high <= previous || high > 0x1fffff) {throw corrupt(`Record positions cannot continue at ${high} x 2^32`);}
      previous = high;
      this.#readBitmap(high * wordRange);
    }
    if (this.#offset !== this.#view.byteLength) {throw corrupt('A bitmap of record positions has the wrong length');}
    return this.#positions.slice(0, this.#count);
  }

  #uint16(): number {
    this.#offset += 2;
    return this.#view.getUint16(this.#offset - 2, true);
  }

  #uint32(): number {
    this.#offset += 4;
    return this.#view.getUint32(this.#offset - 4, true);
  }

  #readBitmap(base: number): void {
    const start = this.#offset;
    const cookie = this.#uint32();
    const hasRuns = (cookie & 0xffff) === cookieWithRuns;
    if (!hasRuns && cookie !== cookieWithoutRuns) {throw corrupt(`Unknown bitmap format ${cookie}`);}
    const count = hasRuns ? (cookie >>> 16) + 1 : this.#uint32();
    if (count > blockSize) {throw corrupt(`A bitmap cannot hold ${count} containers`);}
    const flags = this.#offset;
    if (hasRuns) {this.#offset += Math.ceil(count / 8);}
    const header = this.#offset;
    this.#offset += count * 4;
    const offsets = this.#offset;
    const hasOffsets = !hasRuns || count >= minContainersForOffsets;
    if (hasOffsets) {this.#offset += count * 4;}
    let previous = -1;
    for (let index = 0; index < count; index++) {
      const key = this.#view.getUint16(header + index * 4, true);
      const size = this.#view.getUint16(header + index * 4 + 2, true) + 1;
      if (key <= previous) {throw corrupt('The containers of a bitmap are out of order');}
      if (hasOffsets && this.#view.getUint32(offsets + index * 4, true) !== this.#offset - start) {
        throw corrupt('A bitmap container is not at its offset');
      }
      previous = key;
      const isRun = hasRuns && (this.#view.getUint8(flags + (index >> 3)) & (1 << (index & 7))) !== 0;
      this.#readContainer(base + key * blockSize, size, isRun);
    }
  }

  #readContainer(base: number, size: number, isRun: boolean): void {
    this.#reserve(size);
    const end = this.#count + size;
    if (isRun) {
      let next = 0;
      for (let runs = this.#uint16(); runs > 0; runs--) {
        const first = this.#uint16();
        const last = first + this.#uint16();
        if (first < next || last >= blockSize || this.#count + last - first >= end) {
          throw corrupt('The runs of a bitmap overlap or exceed its size');
        }
        for (let low = first; low <= last; low++) {this.#positions[this.#count++] = base + low;}
        next = last + 1;
      }
    } else if (size > maxArraySize) {
      const start = this.#offset;
      this.#offset += bitmapSize;
      for (let word = 0; word < bitmapSize / 4; word++) {
        let bits = this.#view.getUint32(start + word * 4, true);
        while (bits !== 0) {
          const bit = 31 - Math.clz32(bits & -bits);
          if (this.#count === end) {throw corrupt('A bitmap container holds more positions than it says');}
          this.#positions[this.#count++] = base + word * 32 + bit;
          bits &= bits - 1;
        }
      }
    } else {
      let previous = -1;
      for (let index = 0; index < size; index++) {
        const low = this.#uint16();
        if (low <= previous) {throw corrupt('The positions of a bitmap are out of order');}
        this.#positions[this.#count++] = base + low;
        previous = low;
      }
    }
    if (this.#count !== end) {throw corrupt('A bitmap container holds fewer positions than it says');}
  }

  #reserve(size: number): void {
    if (this.#count + size <= this.#positions.length) {return;}
    const larger = new Float64Array(Math.max(this.#positions.length * 2, this.#count + size, 1024));
    larger.set(this.#positions);
    this.#positions = larger;
  }
}
