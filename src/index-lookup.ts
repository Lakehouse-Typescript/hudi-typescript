import type { FileSlice } from './file-view.js';
import { indexText } from './functions.js';
import type { IndexDefinitions } from './index-definitions.js';
import { MetadataPartition } from './metadata-table.js';
import { columnPath } from './ordering.js';
import type { Condition } from './predicate.js';
import type { RowMerge } from './scan.js';
import { kindOf } from './schema.js';
import type { Settings } from './settings.js';
import { END_OF_TIME } from './snapshot.js';
import type { FileIds, Snapshot } from './snapshot.js';
import { RowFinder } from './tagging.js';

/** @internal Where to look for rows. */
export interface LookupSource {
  readonly snapshot: Snapshot;
  readonly settings: Settings;
  readonly definitions: () => Promise<IndexDefinitions>;
  readonly merge: RowMerge | undefined;
  readonly signal?: AbortSignal | undefined;
}

/** @internal The file groups of some slices. */
export function groupsOf(slices: Iterable<FileSlice>): FileIds {
  const groups = new Map<string, Set<string>>();
  for (const { partition, fileId } of slices) {
    const own = groups.get(partition);
    if (own) {own.add(fileId);} else {groups.set(partition, new Set([fileId]));}
  }
  return groups;
}

/** Record keys of the rows that match, as the secondary indexes of the columns in the condition tell. */
async function indexedKeys({ snapshot, definitions }: LookupSource, condition: Condition): Promise<ReadonlySet<string> | undefined> {
  const { metadata, config, stored } = snapshot;
  const names = metadata?.partitions.filter((name) => name.startsWith(MetadataPartition.secondaryIndex)) ?? [];
  if (!metadata || names.length === 0 || config.mergeRules().mode === 'custom') {return undefined;}
  const known = await definitions();
  let keys: ReadonlySet<string> | undefined;
  for (const name of names) {
    const definition = known.get(name);
    const [column, ...others] = definition?.sourceFields ?? [];
    const type = column === undefined ? undefined : columnPath(stored.fields, column)?.type;
    const text = type && indexText(type);
    // Versions of Java print some floating point numbers with other digits.
    if (!text || column === undefined || others.length > 0 || kindOf(type) === 'float' || kindOf(type) === 'double') {continue;}
    const values = condition.listed(column);
    if (!values) {continue;}
    const found = await metadata.secondaryLookup(name, values.map(text), definition?.version !== 'V1');
    const before = keys;
    keys = before ? new Set([...found].filter((key) => before.has(key))) : found;
  }
  return keys;
}

/**
 * @internal The file groups with the rows for which a condition holds, as the record index and the secondary indexes tell. They know one
 * row of each key. Undefined if they do not help.
 */
export async function indexedGroups(source: LookupSource, condition: Condition, keys: readonly string[] | undefined): Promise<FileIds | undefined> {
  const { snapshot, settings, merge, signal } = source;
  // They are about the table as it is now.
  if (!snapshot.metadata?.has(MetadataPartition.recordIndex) || snapshot.until !== END_OF_TIME) {return undefined;}
  const wanted = keys ?? await indexedKeys(source, condition);
  if (!wanted) {return undefined;}
  const all = [...wanted];
  const finder = new RowFinder(snapshot, settings, await source.definitions(), merge, signal);
  return groupsOf((await finder.find({ keys: all, partitions: undefined, rows: [...all.keys()] }, 'records')).keys());
}
