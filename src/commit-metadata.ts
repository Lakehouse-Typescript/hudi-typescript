import { readAvro } from 'avro-type';
import { corrupt, HudiError } from './errors.js';
import type { StoredInstant } from './instant.js';
import { decodeUtf8, isRecord } from './text.js';
import type { Timeline } from './timeline.js';

/** @internal What a write did to one file. */
export interface WriteStat {
  readonly fileId: string;
  /** Relative to the table's base path. */
  readonly path: string;
  readonly partitionPath: string;
  readonly prevCommit?: string | undefined;
  readonly numWrites: number;
  readonly numDeletes: number;
  readonly numUpdateWrites: number;
  readonly numInserts: number;
  readonly totalWriteBytes: number;
  readonly fileSizeInBytes: number;
  readonly totalLogRecords?: number | undefined;
  readonly totalLogFilesCompacted?: number | undefined;
  readonly totalLogSizeCompacted?: number | undefined;
  readonly totalUpdatedRecordsCompacted?: number | undefined;
  readonly totalLogBlocks?: number | undefined;
  readonly logVersion?: number | undefined;
  readonly logOffset?: number | undefined;
  readonly baseFile?: string | undefined;
  readonly logFiles?: readonly string[] | undefined;
  readonly cdcStats?: ReadonlyMap<string, number> | undefined;
  readonly prevBaseFile?: string | undefined;
  readonly minEventTime?: number | undefined;
  readonly maxEventTime?: number | undefined;
}

/** @internal */
export interface CommitMetadata {
  readonly stats: ReadonlyMap<string, readonly WriteStat[]>;
  /** File groups that the commit took out, by partition. */
  readonly replaced: ReadonlyMap<string, readonly string[]>;
  readonly extra: ReadonlyMap<string, string>;
  readonly operation: string;
  readonly compacted: boolean;
}

const avroMagic = [0x4f, 0x62, 0x6a, 0x01] as const;

/** @internal Reads a timeline file: an Avro file since table version 8, JSON or Avro before. */
export function decodeInstantFile(bytes: Uint8Array): unknown {
  if (avroMagic.every((byte, index) => bytes[index] === byte)) {
    try {
      for (const record of readAvro(bytes).records) {return record;}
    } catch (error) {
      throw corrupt('A timeline file is not valid Avro', error);
    }
    return undefined;
  }
  if (bytes.length === 0) {return undefined;}
  try {return JSON.parse(decodeUtf8(bytes)) as unknown;} catch (error) {throw corrupt('A timeline file is not valid JSON', error);}
}

function entriesOf(value: unknown): [string, unknown][] {
  if (value instanceof Map) {return [...value as Map<string, unknown>];}
  return isRecord(value) ? Object.entries(value) : [];
}

const count = (value: unknown): number => value === null || value === undefined ? 0 : Number(value);
const optionalCount = (value: unknown): number | undefined => value === null || value === undefined ? undefined : Number(value);
const text = (value: unknown): string | undefined => typeof value === 'string' && value !== '' ? value : undefined;

function writeStat(value: unknown): WriteStat {
  if (!isRecord(value)) {throw corrupt('Commit metadata has an invalid write stat');}
  const cdc = entriesOf(value.cdcStats);
  return {
    fileId: text(value.fileId) ?? '', path: text(value.path) ?? '', partitionPath: text(value.partitionPath) ?? '',
    prevCommit: text(value.prevCommit),
    numWrites: count(value.numWrites), numDeletes: count(value.numDeletes), numUpdateWrites: count(value.numUpdateWrites),
    numInserts: count(value.numInserts), totalWriteBytes: count(value.totalWriteBytes), fileSizeInBytes: count(value.fileSizeInBytes),
    totalLogRecords: optionalCount(value.totalLogRecords), totalLogFilesCompacted: optionalCount(value.totalLogFilesCompacted),
    totalLogSizeCompacted: optionalCount(value.totalLogSizeCompacted),
    totalUpdatedRecordsCompacted: optionalCount(value.totalUpdatedRecordsCompacted), totalLogBlocks: optionalCount(value.totalLogBlocks),
    logVersion: optionalCount(value.logVersion), logOffset: optionalCount(value.logOffset), baseFile: text(value.baseFile),
    logFiles: Array.isArray(value.logFiles) ? value.logFiles.map(String) : undefined,
    cdcStats: cdc.length > 0 ? new Map(cdc.map(([path, size]) => [path, count(size)])) : undefined,
    prevBaseFile: text(value.prevBaseFile), minEventTime: optionalCount(value.minEventTime), maxEventTime: optionalCount(value.maxEventTime),
  };
}

/** @internal */
export function parseCommitMetadata(value: unknown): CommitMetadata {
  const record = isRecord(value) ? value : {};
  return {
    stats: new Map(entriesOf(record.partitionToWriteStats).map(([partition, stats]) => [
      partition, Array.isArray(stats) ? stats.map(writeStat) : [],
    ])),
    replaced: new Map(entriesOf(record.partitionToReplaceFileIds).map(([partition, ids]) => [
      partition, Array.isArray(ids) ? ids.map(String) : [],
    ])),
    extra: new Map(entriesOf(record.extraMetadata).flatMap(([key, item]) => typeof item === 'string' ? [[key, item] as const] : [])),
    operation: text(record.operationType) ?? 'UNKNOWN',
    compacted: record.compacted === true,
  };
}

const cached = new WeakMap<Timeline, Map<string, Promise<unknown>>>();

/** @internal The decoded contents of an instant's file. Undefined for an empty one. */
export function instantDetails(timeline: Timeline, instant: StoredInstant, signal?: AbortSignal): Promise<unknown> {
  if (instant.archived?.json !== undefined) {return Promise.resolve(instant.archived.json);}
  let files = cached.get(timeline);
  if (!files) {files = new Map(); cached.set(timeline, files);}
  const key = instant.fileName || `${instant.time} ${instant.action}`;
  let details = files.get(key);
  if (!details) {
    details = timeline.contents(instant, signal).then(decodeInstantFile);
    details.catch(() => {files.delete(key);});
    files.set(key, details);
  }
  return details;
}

const commits = new WeakMap<object, CommitMetadata>();

/** @internal */
export async function commitMetadata(timeline: Timeline, instant: StoredInstant, signal?: AbortSignal): Promise<CommitMetadata> {
  const details = await instantDetails(timeline, instant, signal);
  if (typeof details !== 'object' || details === null) {return parseCommitMetadata(undefined);}
  let parsed = commits.get(details);
  if (!parsed) {parsed = parseCommitMetadata(details); commits.set(details, parsed);}
  return parsed;
}

/** @internal An operation of a compaction plan. */
export interface CompactionOperation {
  readonly baseInstant: string;
  readonly partition: string;
  readonly fileId: string;
  readonly baseFile?: string | undefined;
  readonly logFiles: readonly string[];
}

/** @internal Reads the plan of a requested compaction. */
export function parseCompactionPlan(value: unknown): CompactionOperation[] {
  if (!isRecord(value) || !Array.isArray(value.operations)) {return [];}
  return value.operations.map((operation: unknown) => {
    if (!isRecord(operation)) {throw corrupt('A compaction plan has an invalid operation');}
    return {
      baseInstant: text(operation.baseInstantTime) ?? '', partition: text(operation.partitionPath) ?? '', fileId: text(operation.fileId) ?? '',
      baseFile: text(operation.dataFilePath),
      logFiles: Array.isArray(operation.deltaFilePaths) ? operation.deltaFilePaths.map(String) : [],
    };
  });
}

/** @internal The contents of the requested file of a pending instant. */
export async function requestedDetails(timeline: Timeline, instant: StoredInstant, signal?: AbortSignal): Promise<unknown> {
  const { time, action, archived } = instant;
  if (archived) {return archived.plan ? decodeInstantFile(archived.plan) : undefined;}
  try {
    return await instantDetails(timeline, { ...instant, state: 'requested', fileName: `${time}.${action}.requested` }, signal);
  } catch (error) {
    if (error instanceof HudiError && error.code === 'FILE_NOT_FOUND') {return undefined;}
    throw error;
  }
}
