import { invalid } from './errors.js';
import type { FileSlice } from './file-view.js';
import type { LookupSource } from './index-lookup.js';
import { mapParallel } from './parallel.js';
import { Condition } from './predicate.js';
import { captureKeys, needsKey, readKeys } from './row-keys.js';
import type { RowKey } from './row-keys.js';
import { rowBuilder } from './row-values.js';
import { selectColumns } from './scan.js';
import type { Row } from './schema-builder.js';
import { RECORD_KEY_FIELD } from './schema.js';
import { END_OF_TIME } from './snapshot.js';
import { chooseIndex, keyedRows, RowFinder } from './tagging.js';
import type { IndexChoice } from './tagging.js';

/** @internal Reads the rows with some keys, in the order of the keys. */
export async function readByKeys(source: LookupSource, input: Iterable<RowKey>, names: readonly string[] | undefined): Promise<Row[]> {
  const { snapshot, settings, merge, signal } = source;
  const { config, stored } = snapshot;
  needsKey(config, 'A read by key');
  const fields = selectColumns(snapshot, names);
  const list = captureKeys(config, snapshot.schema, input);
  if (list.length === 0) {return [];}
  const definitions = await source.definitions();
  const choice = await chooseIndex(settings, snapshot, definitions);
  // The record index is about the table as it is now.
  const kind: IndexChoice['kind'] = choice.kind === 'records' && snapshot.until !== END_OF_TIME ? 'files' : choice.kind;
  const requested = readKeys(config, settings, snapshot.schema, list, choice.scope);
  const { keys, partitions, rows } = requested;
  const wanted = [...new Set(keys)];
  // Without the meta columns, a key can only be told from the values of its columns.
  const condition = config.metaFields ? new Condition({ column: RECORD_KEY_FIELD, op: 'in', values: wanted }, stored.fields) : undefined;
  const finder = new RowFinder(snapshot, settings, definitions, merge, signal);
  const slices: Iterable<FileSlice> = kind === 'files' ? await finder.slicesOf(rows, partitions, undefined, { condition, keys: wanted })
    : (await finder.find(requested, kind)).keys();
  const build = rowBuilder(fields);
  const found = await mapParallel([...slices], 8, async (slice) => {
    const own: (readonly [number, Row])[] = [];
    for await (const batch of keyedRows(snapshot, slice, fields, merge, signal, { condition, keys: wanted })) {
      for (let row = 0; row < batch.keys.length; row++) {
        const position = requested.position(batch.keys[row] as string, slice.partition);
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
