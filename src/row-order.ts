import { invalid } from './errors.js';
import { columnPath, comparator, valueAt } from './ordering.js';
import type { Compare } from './ordering.js';
import type { ColumnVector } from './parquet-read.js';
import type { HudiField } from './schema.js';

/**
 * How rows are laid out in files. `linear` sorts by the first column, then by the second and so on, which is best for filters on the
 * first one. `z-order` and `hilbert` keep rows together that are close in all columns.
 */
export type RowLayout = 'linear' | 'z-order' | 'hilbert';

const unordered = new Set(['array', 'map', 'struct', 'variant', 'blob', 'vector']);
const bits = 16;

function valuesOf(columns: readonly ColumnVector[], fields: readonly HudiField[], name: string, rows: number): { values: ArrayLike<unknown>; compare: Compare } {
  const path = columnPath(fields, name);
  if (!path) {throw invalid(`Rows cannot be sorted by ${name}: the table has no such column`);}
  const { type } = path;
  if (unordered.has(typeof type === 'string' ? type : type.type)) {throw invalid(`Rows cannot be sorted by ${name}, whose values have no order`);}
  const column = columns[path.slot] as ColumnVector;
  const values = path.path.length === 0 ? column : Array.from({ length: rows }, (_, row) => valueAt([column[row]], { ...path, slot: 0 }));
  const compare = comparator(type);
  const missing = (value: unknown): boolean => value === null || value === undefined;
  return { values, compare: (left, right) => missing(left) ? missing(right) ? 0 : -1 : missing(right) ? 1 : compare(left, right) };
}

/** Where each value stands among the others, spread over the numbers of 16 bits. */
function ranks({ values, compare }: { values: ArrayLike<unknown>; compare: Compare }, rows: number): Uint16Array {
  const order = Array.from({ length: rows }, (_, row) => row).sort((left, right) => compare(values[left], values[right]));
  const result = new Uint16Array(rows);
  let start = 0;
  for (let at = 0; at < rows; at++) {
    if (at > 0 && compare(values[order[at - 1] as number], values[order[at] as number]) !== 0) {start = at;}
    result[order[at] as number] = Math.floor(start * ((1 << bits) - 1) / Math.max(1, rows - 1));
  }
  return result;
}

/** Turns the coordinates of each row into the bits of its place on a Hilbert curve, after John Skilling's "Programming the Hilbert curve". */
function hilbert(axes: readonly Uint16Array[], rows: number): void {
  const last = axes.length - 1;
  const point = axes.map(() => 0);
  const top = 1 << (bits - 1);
  for (let row = 0; row < rows; row++) {
    for (const [axis, values] of axes.entries()) {point[axis] = values[row] as number;}
    let first = point[0] as number;
    for (let bit = top; bit > 1; bit >>= 1) {
      const low = bit - 1;
      for (let axis = 0; axis <= last; axis++) {
        const value = axis === 0 ? first : point[axis] as number;
        if ((value & bit) !== 0) {first ^= low; continue;}
        const swap = (first ^ value) & low;
        first ^= swap;
        if (axis > 0) {point[axis] = value ^ swap;}
      }
    }
    point[0] = first;
    for (let axis = 1; axis <= last; axis++) {point[axis] = (point[axis] as number) ^ (point[axis - 1] as number);}
    let turn = 0;
    for (let bit = top; bit > 1; bit >>= 1) {if (((point[last] as number) & bit) !== 0) {turn ^= bit - 1;}}
    for (const [axis, values] of axes.entries()) {values[row] = (point[axis] as number) ^ turn;}
  }
}

/** @internal The rows of some columns in a new order. Rows that are equal keep theirs. */
export function sortRows(columns: readonly ColumnVector[], fields: readonly HudiField[], by: readonly string[], layout: RowLayout, rows: number): number[] {
  const keys = by.map((name) => valuesOf(columns, fields, name, rows));
  const order = Array.from({ length: rows }, (_, row) => row);
  if (layout === 'linear' || keys.length < 2) {
    return order.sort((left, right) => {
      for (const { values, compare } of keys) {
        const result = compare(values[left], values[right]);
        if (result !== 0) {return result;}
      }
      return left - right;
    });
  }
  const axes = keys.map((key) => ranks(key, rows));
  if (layout === 'hilbert') {hilbert(axes, rows);}
  // The axis with the highest bit that differs decides, as if the bits of all axes were one long number.
  return order.sort((left, right) => {
    let most = 0;
    let result = 0;
    for (const values of axes) {
      const [one, other] = [values[left] as number, values[right] as number];
      const difference = one ^ other;
      if (most < difference && most < (most ^ difference)) {most = difference; result = one - other;}
    }
    return result === 0 ? left - right : result;
  });
}
