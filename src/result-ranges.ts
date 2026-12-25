import { parseBloomFilter } from './bloom-filter.js';
import { statsRange } from './column-range.js';
import { printedText, resultKey } from './functions.js';
import { IndexDefinitions } from './index-definitions.js';
import type { IndexDefinition } from './index-definitions.js';
import { MetadataPartition } from './metadata-table.js';
import type { MetadataTable } from './metadata-table.js';
import type { TestedResult, ValueRange } from './predicate.js';
import { kindOf } from './schema.js';
import type { HudiType } from './schema.js';
import type { HudiStorage } from './storage.js';
import type { TableConfig } from './table-config.js';
import { decodeUtf8 } from './text.js';

/** @internal What is known about something in each file, by the file's path. */
export type FileRanges = ReadonlyMap<string, ValueRange>;

type File = { readonly partition: string; readonly name: string };

/** Types whose equal values have one text, wherever it was written. */
const printed = new Set(['boolean', 'int', 'long', 'date', 'string', 'uuid', 'enum', 'decimal', 'timestamp_ntz', 'timestamp_ntz_millis']);

async function rangesIn(metadata: MetadataTable, { name, type }: IndexDefinition, column: string, result: HudiType, files: readonly File[]): Promise<FileRanges> {
  if (type === MetadataPartition.columnStats) {
    return new Map([...await metadata.columnStats(files, [column], name)].flatMap(([path, stats]) => {
      const own = stats.get(column);
      const range = own && statsRange(own, result);
      return range ? [[path, range]] : [];
    }));
  }
  if (type !== MetadataPartition.bloomFilters || !printed.has(kindOf(result))) {return new Map();}
  const print = printedText(result, column);
  return new Map(Array.from(await metadata.bloomFilters(files, name), ([path, stored]) => {
    const filter = parseBloomFilter(decodeUtf8(stored.bytes), stored.type);
    return [path, { nulls: true, values: true, mightHave: (value) => filter.mightContain(print(value)) }];
  }));
}

/** Puts together what two indexes say about the same values. */
function both(left: ValueRange | undefined, right: ValueRange): ValueRange {
  if (!left) {return right;}
  const [first, second] = [left.mightHave, right.mightHave];
  return {
    min: left.min ?? right.min, max: left.max ?? right.max, nulls: left.nulls && right.nulls, values: left.values && right.values,
    mightHave: first && second ? (value) => first(value) && second(value) : first ?? second,
  };
}

/** @internal What expression indexes know about the results that a condition tests, by the key of the result. */
export async function resultRanges(
  storage: HudiStorage, config: TableConfig, metadata: MetadataTable, wanted: ReadonlyMap<string, TestedResult>, files: readonly File[],
): Promise<ReadonlyMap<string, FileRanges>> {
  const indexes = metadata.partitions.filter((name) => name.startsWith(MetadataPartition.expressionIndex));
  if (indexes.length === 0) {return new Map();}
  const definitions = await IndexDefinitions.load(storage, config);
  const found = new Map<string, FileRanges>();
  await Promise.all(indexes.map(async (name) => {
    const definition = definitions.get(name);
    const [column, ...others] = definition?.sourceFields ?? [];
    if (!definition || column === undefined || others.length > 0) {return;}
    const key = resultKey(column, definition.function, definition.options);
    const result = wanted.get(key);
    // Whoever wrote the index may have had another time zone.
    if (!result || result.usesZone) {return;}
    const own = await rangesIn(metadata, definition, column, result.type, files);
    const known = found.get(key) ?? new Map<string, ValueRange>();
    found.set(key, new Map([...known, ...Array.from(own, ([path, range]) => [path, both(known.get(path), range)] as const)]));
  }));
  return found;
}
