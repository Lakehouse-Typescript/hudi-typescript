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

/** @internal Lists the blocks of a slice's log files that count, in the order in which they apply. */
export async function scanLogs(storage: HudiStorage, logs: readonly LogFile[], options: LogScanOptions): Promise<ScannedBlock[]> {
  const { timeline, until, within, signal, open } = options;
  const files = await mapParallel(logs.filter(({ cdc }) => !cdc), 8, async (file) => {
    const found: LogBlock[] = [];
    const source = open?.(file) ?? storageSource(storage, file.path, file.size, signal);
    for await (const block of readLogBlocks(source)) {found.push(block);}
    return { file, found };
  });
  const byInstant = new Map<string, ScannedBlock[]>();
  const older = timeline.config.version < 8;
  for (const { file, found } of files) {
    for (const block of found) {
      if (block.kind === 'corrupt') {continue;}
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
