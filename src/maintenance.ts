import { archiveTable, isFull } from './archiving.js';
import { clean, cleanScope } from './cleaning.js';
import { cluster } from './clustering.js';
import { compact } from './compaction.js';
import { isCompactionDue, serviceMetadata } from './metadata-service.js';
import type { ProgressOperation } from './progress.js';
import { removeLitter } from './rollback.js';
import { Settings } from './settings.js';
import { enter } from './transaction.js';
import type { Published } from './write-context.js';

/**
 * @internal The upkeep that follows a commit. It does no harm to put it off, so a failure is only reported.
 */
export async function maintain({ context, timeline, metadata }: Published): Promise<void> {
  const { signal, onProgress } = context;
  const settings = new Settings(timeline.config, context.given);
  const attempt = async (operation: ProgressOperation, task: () => Promise<unknown>): Promise<void> => {
    try {await task();} catch (error) {onProgress?.({ operation, phase: 'failed', filesProcessed: 0, error });}
  };
  if (settings.flag('hoodie.compact.inline', false) && timeline.config.type === 'merge-on-read') {
    const last = timeline.of('commit', 'completed').at(-1);
    const deltas = timeline.of('deltacommit', 'completed').filter(({ completionTime = '' }) => !last || completionTime > last.time);
    if (deltas.length >= settings.number('hoodie.compact.inline.max.delta.commits', 5, 1)) {await attempt('compact', () => compact(context));}
  }
  if (settings.flag('hoodie.clustering.inline', false)) {
    const last = timeline.of('replacecommit', 'completed').at(-1);
    const commits = timeline.commits.filter(({ time }) => !last || time > last.time);
    if (commits.length >= settings.number('hoodie.clustering.inline.max.commits', 4, 1)) {await attempt('cluster', () => cluster(context));}
  }
  if (settings.flag('hoodie.clean.automatic', true)) {
    await attempt('clean', async () => {
      const last = timeline.of('clean', 'completed').at(-1);
      const commits = timeline.commits.filter(({ completionTime = '' }) => !last || completionTime > last.time);
      const isDue = commits.length >= settings.number('hoodie.clean.trigger.max.commits', settings.number('hoodie.clean.max.commits', 1, 1), 1);
      const isPending = timeline.of('clean').some(({ state }) => state !== 'completed');
      if (isPending || isDue && await cleanScope(timeline, settings, signal)) {await clean(context);}
    });
  }
  const servesMetadata = metadata !== undefined && isCompactionDue(metadata, settings);
  if (!servesMetadata && !isFull(timeline, settings)) {return;}
  await attempt('archive', () => enter(context, async ({ storage, timeline: now, settings: current }) => {
    const served = metadata && (servesMetadata ? await serviceMetadata(storage, now, current, signal) : metadata);
    if (isFull(now, current)) {await archiveTable(storage, now, served, current, signal);}
    await removeLitter(now, storage, current);
  }));
}
