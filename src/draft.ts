import type { BloomFilterType } from './bloom-filter.js';
import type { WriteStat } from './commit-metadata.js';
import type { ColumnSummary } from './parquet-write.js';
import type { HudiStruct } from './schema.js';
import type { FileIds, Snapshot } from './snapshot.js';

/** @internal A data file that a commit adds. */
export interface WrittenFile {
  readonly stat: WriteStat;
  /** The file's columns by name, as far as statistics are kept of them. */
  readonly columns: ReadonlyMap<string, ColumnSummary>;
  /** Of base files, in tables that want one. */
  readonly bloomFilter?: { readonly type: BloomFilterType; readonly text: string } | undefined;
}

/** @internal Keys of rows that are new in a file group. */
export interface AddedKeys {
  readonly partition: string;
  readonly fileId: string;
  readonly keys: readonly string[];
}

/** @internal Keys of rows that a partition no longer has. */
export interface RemovedKeys {
  readonly partition: string;
  readonly keys: readonly string[];
}

/** @internal What a commit is going to change. */
export interface Draft {
  readonly files: readonly WrittenFile[];
  /** File groups that the commit takes out, by partition. */
  readonly replaced?: ReadonlyMap<string, readonly string[]> | undefined;
  /** For compactions: the files of each file group that its new base file stands for. Others may have joined the group meanwhile. */
  readonly compacts?: ReadonlyMap<string, ReadonlySet<string>> | undefined;
  /** Partitions whose every row the commit replaces, so that no one else can have added some meanwhile. */
  readonly overwrites?: ReadonlySet<string> | 'all' | undefined;
  readonly added?: readonly AddedKeys[] | undefined;
  /** Keys that moved to another partition are in both lists. */
  readonly removed?: readonly RemovedKeys[] | undefined;
  readonly extra?: ReadonlyMap<string, string> | undefined;
  /** The table's columns from this commit on, unless they stay the same. */
  readonly schema?: HudiStruct | undefined;
  /** Whether file groups that others changed meanwhile now have a key that this commit adds. */
  readonly clashes?: ((now: Snapshot, changed: FileIds) => Promise<boolean>) | undefined;
}

/** @internal Whether the commit wrote a file into a group that was there before. */
export function changesGroup({ prevBaseFile, logFiles, prevCommit }: WriteStat): boolean {
  return prevBaseFile !== undefined || logFiles !== undefined && prevCommit !== undefined && prevCommit !== 'null';
}
