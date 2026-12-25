import { HudiError } from './errors.js';
import type { Snapshot } from './snapshot.js';
import { readTableConfig } from './table-config.js';
import { loadTimeline } from './timeline.js';
import type { Timeline } from './timeline.js';

/** @internal */
export const isMissingFile = (error: unknown): boolean => error instanceof HudiError && error.code === 'FILE_NOT_FOUND';

const completed = (timeline: Timeline): string => timeline.instants.filter(({ state }) => state === 'completed').map(({ time }) => time).join();

/** @internal Whether an error comes from a file that is gone because others changed the table after the snapshot was taken. */
export async function isOutdated(error: unknown, { storage, timeline }: Snapshot, signal?: AbortSignal): Promise<boolean> {
  if (!isMissingFile(error)) {return false;}
  const config = await readTableConfig(storage, signal);
  return config !== undefined && completed(await loadTimeline(storage, config, signal)) !== completed(timeline);
}
