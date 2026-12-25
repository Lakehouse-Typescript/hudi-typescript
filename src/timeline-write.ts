import { writeAvro } from 'avro-type';
import type { CommitMetadata, WriteStat } from './commit-metadata.js';
import { HudiCommitConflictError } from './errors.js';
import type { InstantAction } from './instant.js';
import { joinKey } from './storage.js';
import type { WritableStorage } from './storage.js';
import type { TableConfig } from './table-config.js';
import { timelineSchemas } from './timeline-schemas.js';

/** @internal A record of a timeline file. Maps are given as `Map`, and fields left out are null. */
export type TimelineRecord = Readonly<Record<string, unknown>>;

const parsed = new Map<string, Parameters<typeof writeAvro>[0]>();

/** @internal The Avro file that a timeline instant keeps its details in. */
export function encodeInstantFile(kind: keyof typeof timelineSchemas, record: TimelineRecord): Uint8Array {
  let schema = parsed.get(kind);
  if (!schema) {
    schema = JSON.parse(timelineSchemas[kind]) as Parameters<typeof writeAvro>[0];
    parsed.set(kind, schema);
  }
  return writeAvro(schema, [record as Record<string, never>], { codec: 'null' });
}

const long = (value: number | undefined): bigint => BigInt(value ?? 0);

function statRecord(stat: WriteStat): TimelineRecord {
  const { cdcStats, prevBaseFile, minEventTime, maxEventTime, logVersion, logOffset, baseFile, logFiles } = stat;
  return {
    fileId: stat.fileId, path: stat.path, prevCommit: stat.prevCommit ?? 'null', partitionPath: stat.partitionPath,
    numWrites: long(stat.numWrites), numDeletes: long(stat.numDeletes), numUpdateWrites: long(stat.numUpdateWrites), numInserts: long(stat.numInserts),
    totalWriteBytes: long(stat.totalWriteBytes), fileSizeInBytes: long(stat.fileSizeInBytes), totalWriteErrors: 0n,
    totalLogRecords: long(stat.totalLogRecords), totalLogFilesCompacted: long(stat.totalLogFilesCompacted),
    totalLogSizeCompacted: long(stat.totalLogSizeCompacted), totalUpdatedRecordsCompacted: long(stat.totalUpdatedRecordsCompacted),
    totalLogBlocks: long(stat.totalLogBlocks), totalCorruptLogBlock: 0n, totalRollbackBlocks: 0n, totalLogReadTimeMs: 0n,
    ...(cdcStats && { cdcStats: new Map([...cdcStats].map(([path, size]) => [path, BigInt(size)])) }),
    ...(prevBaseFile !== undefined && { prevBaseFile }), ...(baseFile !== undefined && { baseFile }), ...(logFiles && { logFiles: [...logFiles] }),
    ...(logVersion !== undefined && { logVersion, logOffset: long(logOffset) }),
    ...(minEventTime !== undefined && { minEventTime: BigInt(minEventTime) }), ...(maxEventTime !== undefined && { maxEventTime: BigInt(maxEventTime) }),
  };
}

/** @internal The file of a completed commit, delta commit or replace commit. */
export function encodeCommit(action: 'commit' | 'deltacommit' | 'replacecommit', { stats, replaced, extra, operation, compacted }: CommitMetadata): Uint8Array {
  return encodeInstantFile(action === 'replacecommit' ? 'replace' : 'commit', {
    partitionToWriteStats: new Map([...stats].map(([partition, items]) => [partition, items.map(statRecord)])),
    compacted, extraMetadata: new Map(extra), version: 1, operationType: operation,
    ...(action === 'replacecommit' && { partitionToReplaceFileIds: new Map([...replaced].map(([partition, ids]) => [partition, [...ids]])) }),
  });
}

/** @internal */
export const noCommitDetails: CommitMetadata = { stats: new Map(), replaced: new Map(), extra: new Map(), operation: 'UNKNOWN', compacted: false };

/** The action in the name of a pending instant's inflight file. */
function inflightName(time: string, action: InstantAction): string {
  return action === 'commit' ? `${time}.inflight` : `${time}.${action}.inflight`;
}

/** @internal Writes the files of a layout 2 timeline. */
export class TimelineWriter {
  constructor(readonly storage: WritableStorage, readonly config: TableConfig) {}

  private path(name: string): string {return joinKey(this.config.timelineFolder, name);}

  private async create(name: string, contents: Uint8Array): Promise<void> {
    if (!await this.storage.create(this.path(name), contents)) {
      throw new HudiCommitConflictError(`Another writer already created ${name} in ${this.storage.location}`);
    }
  }

  request(time: string, action: InstantAction, contents: Uint8Array = new Uint8Array()): Promise<void> {
    return this.create(`${time}.${action}.requested`, contents);
  }

  start(time: string, action: InstantAction, contents: Uint8Array = new Uint8Array()): Promise<void> {
    return this.create(inflightName(time, action), contents);
  }

  /** Publishes the instant. `action` is what a completed one is called, such as `commit` for a compaction. */
  complete(time: string, action: InstantAction, completionTime: string, contents: Uint8Array = new Uint8Array()): Promise<void> {
    return this.create(`${time}_${completionTime}.${action}`, contents);
  }

  /** Makes a running instant one that has not begun. */
  withdraw(time: string, action: InstantAction): Promise<void> {
    return this.storage.remove(this.path(inflightName(time, action)));
  }

  /** Takes a pending instant off the timeline. The requested file goes last, so an interrupted removal can go on. */
  async remove(time: string, action: InstantAction): Promise<void> {
    await this.withdraw(time, action);
    await this.storage.remove(this.path(`${time}.${action}.requested`));
  }
}
