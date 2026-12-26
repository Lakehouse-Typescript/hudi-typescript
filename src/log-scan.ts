import { commitMetadata } from './commit-metadata.js';
import { corrupt } from './errors.js';
import type { LogFile } from './file-names.js';
import { Header, readLogBlocks } from './log-format.js';
import type { LogBlock } from './log-format.js';
import { mapParallel } from './parallel.js';
import { storageSource } from './parquet-read.js';
import type { ByteSource } from './parquet-read.js';
import type { HudiStorage } from './storage.js';
import type { Timeline } from './timeline.js';

/** @internal A block of changes, with the file it is in. */
export interface ScannedBlock {
  readonly block: LogBlock;
  readonly file: LogFile;
  /** The commit that wrote it. */
  readonly instant: string;
}

/** @internal */
export interface LogScanOptions {
  readonly timeline: Timeline;
  /** Skips blocks of later instants. */
  readonly until: string;
  /** Skips data blocks of instants for which this is false. */
  readonly within?: ((instant: string) => boolean) | undefined;
  readonly signal?: AbortSignal | undefined;
  readonly open?: ((file: LogFile) => ByteSource) | undefined;
}

// Only a damaged log needs this lookup. A writer may have started another
// block after the last committed byte, particularly in pre-v8 shared logs.
async function committedLength(file: LogFile, { timeline, until, within, signal }: LogScanOptions): Promise<number | undefined> {
  const versioned = timeline.config.version >= 8;
  for await (const commit of timeline.commitsBack(versioned ? file.instant : until)) {
    if (commit.time < file.instant) {break;}
    if (within && !within(commit.time)) {continue;}
    const { stats } = await commitMetadata(timeline, commit, signal);
    const stat = stats.get(file.partition)?.find(({ path }) => path === file.path);
    if (stat) {return stat.fileSizeInBytes || (stat.logOffset ?? 0) + stat.totalWriteBytes || undefined;}
  }
  // A versioned log belongs to a single completed write, even when archived
  // commit metadata has no byte counts. Older names only identify a base file.
  return versioned && timeline.isCompleted(file.instant) && (!within || within(file.instant)) ? undefined : 0;
}

async function scanFile(source: ByteSource, file: LogFile, options: LogScanOptions): Promise<LogBlock[]> {
  const found: LogBlock[] = [];
  for await (const block of readLogBlocks(source)) {found.push(block);}
  const broken = found.find(({ kind }) => kind === 'corrupt');
  if (!broken && found.length > 0) {return found;}
  const length = await committedLength(file, options);
  if (length === 0) {return found.filter(({ kind }) => kind !== 'corrupt');}
  if (length !== undefined && length < source.size) {
    // A malformed suffix can also invalidate the preceding block's lookahead.
    const prefix: LogBlock[] = [];
    for await (const block of readLogBlocks({ size: length, read: (start, end) => source.read(start, end) })) {
      if (block.kind === 'corrupt') {throw corrupt(`Corrupt block in ${file.path} at byte ${block.offset}`);}
      prefix.push(block);
    }
    if (prefix.length > 0) {return prefix;}
  }
  throw corrupt(`Corrupt block in ${file.path} at byte ${broken?.offset ?? 0}`);
}

/** @internal Lists the blocks of a slice's log files that count, in the order in which they apply. */
export async function scanLogs(storage: HudiStorage, logs: readonly LogFile[], options: LogScanOptions): Promise<ScannedBlock[]> {
  const { timeline, until, within, signal, open } = options;
  const older = timeline.config.version < 8;
  const visible = logs.filter(({ cdc, instant }) => !cdc && (older || instant <= until));
  const files = await mapParallel(visible, 8, async (file) => {
    const source = open?.(file) ?? storageSource(storage, file.path, file.size, signal);
    return { file, found: await scanFile(source, file, options) };
  });
  const byInstant = new Map<string, ScannedBlock[]>();
  for (const { file, found } of files) {
    for (const block of found) {
      const instant = block.header.get(Header.instantTime) ?? '';
      if (block.kind === 'command') {
        const target = block.header.get(Header.targetInstantTime);
        if (block.header.get(Header.commandType) === '0' && target !== undefined) {byInstant.delete(target);}
        continue;
      }
      if (instant > until || older && !timeline.isCompleted(instant) || within && !within(instant)) {continue;}
      const blocks = byInstant.get(instant);
      if (blocks) {blocks.push({ block, file, instant });} else {byInstant.set(instant, [{ block, file, instant }]);}
    }
  }
  return dropCompacted(byInstant);
}

/** A compacted block repeats the changes of the blocks it lists, so those are left out and it takes their place. */
function dropCompacted(byInstant: ReadonlyMap<string, ScannedBlock[]>): ScannedBlock[] {
  const compactedInto = new Map<string, string>();
  const taken = new Set<string>();
  const newestFirst: ScannedBlock[][] = [];
  for (const instant of [...byInstant.keys()].reverse()) {
    const blocks = byInstant.get(instant) ?? [];
    const compacted = blocks[0]?.block.header.get(Header.compactedBlockTimes);
    if (compacted) {
      const target = compactedInto.get(instant) ?? instant;
      for (const original of compacted.split(',')) {compactedInto.set(original, target);}
      continue;
    }
    const target = compactedInto.get(instant);
    if (target === undefined) {newestFirst.push(blocks); continue;}
    if (taken.has(target)) {continue;}
    taken.add(target);
    newestFirst.push(byInstant.get(target) ?? []);
  }
  return newestFirst.reverse().flat();
}
