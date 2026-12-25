import { invalid } from './errors.js';
import type { FileSlice } from './file-view.js';
import type { LookupSource } from './index-lookup.js';
import { mapParallel } from './parallel.js';
import { Condition } from './predicate.js';
import { needsKey, readKeys } from './row-keys.js';
import type { RowKey } from './row-keys.js';
import { rowBuilder } from './row-values.js';
import { selectColumns } from './scan.js';
import type { Row } from './schema-builder.js';
import { RECORD_KEY_FIELD } from './schema.js';
import { END_OF_TIME } from './snapshot.js';
import { chooseIndex, keyedRows, RowFinder } from './tagging.js';
import type { IndexChoice } from './tagging.js';

const separator = '\n';

/** @internal Reads the rows with some keys, in the order of the keys. */
export async function readByKeys(source: LookupSource, list: readonly RowKey[], names: readonly string[] | undefined): Promise<Row[]> {
  const { snapshot, settings, merge, signal } = source;
  const { config, stored } = snapshot;
  needsKey(config, 'A read by key');
  const fields = selectColumns(snapshot, names);
  if (list.length === 0) {return [];}
  const definitions = await source.definitions();
  const choice = await chooseIndex(settings, snapshot, definitions);
  // The record index is about the table as it is now.
  const kind: IndexChoice['kind'] = choice.kind === 'records' && snapshot.until !== END_OF_TIME ? 'files' : choice.kind;
  const { keys, partitions: given } = readKeys(config, settings, snapshot.schema, list);
  const partitions = choice.scope === 'table' ? undefined : given;
  const placeOf = (key: string, partition: string): string => partitions ? `${partition}${separator}${key}` : key;
  const places = new Map<string, number>();
  for (const [row, key] of keys.entries()) {
    const place = placeOf(key, partitions?.[row] ?? '');
    if (!places.has(place)) {places.set(place, row);}
  }
  const rows = [...places.values()];
  const wanted = [...new Set(keys)];
  // Without the meta columns, a key can only be told from the values of its columns.
  const condition = config.metaFields ? new Condition({ column: RECORD_KEY_FIELD, op: 'in', values: wanted }, stored.fields) : undefined;
  const finder = new RowFinder(snapshot, settings, definitions, merge, signal);
  const slices: Iterable<FileSlice> = kind === 'files' ? await finder.slicesOf(rows, partitions, undefined, { condition, keys: wanted })
    : (await finder.find({ keys, partitions, rows }, kind)).keys();
  const build = rowBuilder(fields);
  const found = await mapParallel([...slices], 8, async (slice) => {
    const own: (readonly [number, Row])[] = [];
    for await (const batch of keyedRows(snapshot, slice, fields, merge, signal, { condition, keys: wanted })) {
      for (let row = 0; row < batch.keys.length; row++) {
        const position = places.get(placeOf(batch.keys[row] as string, slice.partition));
        if (position !== undefined) {own.push([position, build(batch.columns, row)]);}
      }
    }
    return own;
  });
  return found.flat().sort(([left], [right]) => left - right).map(([, row]) => row);
}

/** @internal The one row with a key. */
export async function readByKey(source: LookupSource, key: RowKey, names: readonly string[] | undefined): Promise<Row | undefined> {
  const [row, ...others] = await readByKeys(source, [key], names);
  if (others.length > 0) {throw invalid(`${others.length + 1} rows have this key. Use getAll, or an object that has the partition columns too`);}
  return row;
}
