import type { ColumnVector } from './parquet-read.js';

/** @internal New values of some rows by their position, or null for a row that goes. */
export type RowEdits = ReadonlyMap<number, readonly unknown[] | null>;

const maxArguments = 10_000;

type Numbers = BigInt64Array | Float64Array | Float32Array | Int32Array;

/** The kind of a vector of numbers without nulls. Other vectors are plain arrays. */
function numbersOf(vector: ColumnVector): (new (length: number) => Numbers) | undefined {
  for (const kind of [BigInt64Array, Float64Array, Int32Array, Float32Array]) {if (vector instanceof kind) {return kind;}}
  return undefined;
}

/** @internal One vector of the parts of a column. */
export function joinVectors(parts: readonly ColumnVector[], rows: number): ColumnVector {
  if (parts.length === 1) {return parts[0] as ColumnVector;}
  const kind = parts[0] && numbersOf(parts[0]);
  if (!kind || !parts.every((part) => part instanceof kind)) {
    const lists = parts.map((part) => Array.isArray(part) ? part as unknown[] : Array.from(part));
    let all: unknown[] = [];
    for (let at = 0; at < lists.length; at += maxArguments) {all = all.concat(...lists.slice(at, at + maxArguments));}
    return all;
  }
  const joined = new kind(rows);
  let at = 0;
  for (const part of parts) {joined.set(part as ArrayLike<never>, at); at += part.length;}
  return joined;
}

/** @internal The values of some rows. */
export function pickRows(vector: ColumnVector, rows: ArrayLike<number>): ColumnVector {
  const { length } = rows;
  const kind = numbersOf(vector);
  const picked = kind ? new kind(length) : Array<unknown>(length);
  for (let index = 0; index < length; index++) {picked[index] = vector[rows[index] as number] as never;}
  return picked;
}

function withValues(vector: ColumnVector, slot: number, edits: RowEdits): ColumnVector {
  if (edits.size === 0) {return vector;}
  // Keep the vector itself when every edit leaves this column alone. Object.is distinguishes signed zeros.
  let same = true;
  for (const [row, values] of edits) {
    if (!Object.is(vector[row], values?.[slot])) {same = false; break;}
  }
  if (same) {return vector;}
  let fits = numbersOf(vector) !== undefined;
  if (fits) {
    const kind = vector instanceof BigInt64Array ? 'bigint' : 'number';
    for (const values of edits.values()) {if (typeof values?.[slot] !== kind) {fits = false; break;}}
  }
  const changed = fits ? (vector as Numbers).slice() : Array.from(vector);
  for (const [row, values] of edits) {changed[row] = values?.[slot] as never;}
  return changed;
}

/** @internal Columns after some of their rows changed or went. `kept` has the old positions of the rows if some went. */
export function editRows(columns: readonly ColumnVector[], rows: number, edits: RowEdits): { readonly rows: number; readonly columns: readonly ColumnVector[]; readonly kept?: Uint32Array } {
  let gone = 0;
  for (const values of edits.values()) {if (values === null) {gone++;}}
  if (gone === 0) {return { rows, columns: columns.map((vector, slot) => withValues(vector, slot, edits)) };}
  const kept = new Uint32Array(rows - gone);
  const moved = new Map<number, readonly unknown[]>();
  let next = 0;
  for (let row = 0; row < rows; row++) {
    const values = edits.get(row);
    if (values === null) {continue;}
    if (values) {moved.set(next, values);}
    kept[next++] = row;
  }
  return { rows: kept.length, columns: columns.map((vector, slot) => withValues(pickRows(vector, kept), slot, moved)), kept };
}
