import { fileUri, relativePath } from './file-uri.js';
import { joinKey } from './storage.js';
import type { HudiStorage } from './storage.js';
import { entriesOf, isRecord } from './text.js';
import { encodeInstantFile } from './timeline-write.js';

/** @internal What a clean removes. */
export interface CleanPlan {
  readonly policy: string;
  /** The first commit whose files all stay. Undefined when versions are counted instead. */
  readonly earliest?: { readonly time: string; readonly action: string } | undefined;
  readonly lastCommit: string;
  /** Names of files, by partition. */
  readonly files: ReadonlyMap<string, readonly string[]>;
  /** Partitions that have no files left. */
  readonly partitions: readonly string[];
  readonly extra: ReadonlyMap<string, string>;
}

/** @internal Files that the plans of a clean call a savepoint's own. */
export const SAVEPOINTS_KEY = 'savepointed_timestamps';

/** @internal */
export function encodeCleanPlan(storage: HudiStorage, { policy, earliest, lastCommit, files, partitions, extra }: CleanPlan): Uint8Array {
  return encodeInstantFile('cleanerPlan', {
    earliestInstantToRetain: earliest ? { timestamp: earliest.time, action: earliest.action, state: 'COMPLETED' } : null,
    lastCompletedCommitTimestamp: lastCommit, policy, filesToBeDeletedPerPartition: new Map(), version: 2,
    filePathsToBeDeletedPerPartition: new Map(Array.from(files, ([partition, names]) =>
      [partition, names.map((name) => ({ filePath: fileUri(storage, joinKey(partition, name)), isBootstrapBaseFile: false }))])),
    partitionsToBeDeleted: [...partitions], extraMetadata: new Map(extra),
  });
}

const textOf = (value: unknown): string => typeof value === 'string' ? value : '';

/** @internal The first commit that a clean kept, as its plan or its result has it. */
export function parseCleanPlan(storage: HudiStorage, value: unknown): CleanPlan | undefined {
  if (!isRecord(value)) {return undefined;}
  const { earliestInstantToRetain: earliest, policy, lastCompletedCommitTimestamp, partitionsToBeDeleted, extraMetadata } = value;
  const files = new Map<string, string[]>();
  for (const [partition, names] of entriesOf(value.filesToBeDeletedPerPartition)) {if (Array.isArray(names)) {files.set(partition, names.map(String));}}
  for (const [partition, paths] of entriesOf(value.filePathsToBeDeletedPerPartition)) {
    // The files that a table was bootstrapped from belong to someone else.
    const own = (Array.isArray(paths) ? paths : []).filter(isRecord).filter(({ isBootstrapBaseFile }) => isBootstrapBaseFile !== true);
    const start = partition === '' ? 0 : partition.length + 1;
    files.set(partition, own.map(({ filePath }) => relativePath(storage, textOf(filePath)).slice(start)));
  }
  return {
    policy: textOf(policy), lastCommit: textOf(lastCompletedCommitTimestamp), files,
    ...(isRecord(earliest) && textOf(earliest.timestamp) !== '' && { earliest: { time: textOf(earliest.timestamp), action: textOf(earliest.action) } }),
    partitions: Array.isArray(partitionsToBeDeleted) ? partitionsToBeDeleted.map(String) : [],
    extra: new Map(entriesOf(extraMetadata).map(([key, item]) => [key, textOf(item)])),
  };
}

/** @internal The file of a finished clean. */
export function encodeClean(time: string, startedAt: number, { policy, earliest, lastCommit, files, extra }: CleanPlan, dropped: ReadonlySet<string>): Uint8Array {
  const partitions = new Map([...[...dropped].map((partition) => [partition, []] as const), ...files]);
  return encodeInstantFile('clean', {
    startCleanTime: time, timeTakenInMillis: BigInt(Date.now() - startedAt), totalFilesDeleted: [...files.values()].reduce((sum, names) => sum + names.length, 0),
    earliestCommitToRetain: earliest?.time ?? '', lastCompletedCommitTimestamp: lastCommit, version: 2, bootstrapPartitionMetadata: new Map(), extraMetadata: new Map(extra),
    partitionMetadata: new Map(Array.from(partitions, ([partition, names]) => [partition, {
      partitionPath: partition, policy, deletePathPatterns: [...names], successDeleteFiles: [...names], failedDeleteFiles: [], isPartitionDeleted: dropped.has(partition),
    }])),
  });
}
