import { nextInstant } from './clock.js';
import { requestedDetails } from './commit-metadata.js';
import type { Draft } from './draft.js';
import { hasLiveWriter, Heartbeat, isAbandoned } from './heartbeat.js';
import { IndexDefinitions } from './index-definitions.js';
import type { StoredInstant } from './instant.js';
import { removeMarkers } from './markers.js';
import type { ProgressCallback } from './progress.js';
import { removeWrites, writtenFiles } from './rollback.js';
import { takeSettings } from './settings.js';
import type { HudiSettings, Settings } from './settings.js';
import { Snapshot } from './snapshot.js';
import { TimelineWriter } from './timeline-write.js';
import type { Timeline } from './timeline.js';
import { conclude, enter, publish, transactionOf } from './transaction.js';
import type { Begun, Completion, Transaction } from './transaction.js';
import type { WriteContext } from './write-context.js';

/** Options that all table services take. Any setting of Hudi goes in by its own name and holds for this call only. */
export interface ServiceOptions extends HudiSettings {
  readonly signal?: AbortSignal;
  readonly onProgress?: ProgressCallback;
}

/** @internal Services that make a plan first, which any writer can carry out. */
export type PlannedAction = 'compaction' | 'clustering';

/** @internal */
export function serviceContext(context: WriteContext, options: ServiceOptions): WriteContext {
  return { ...context, given: new Map([...context.given, ...takeSettings(options)]), signal: options.signal, onProgress: options.onProgress };
}

/** @internal What a plan is made from. The caller holds the table's lock. */
export interface Planning {
  readonly snapshot: Snapshot;
  readonly settings: Settings;
  readonly definitions: IndexDefinitions;
}

/** @internal Puts a plan on the timeline. Returns its instant, or undefined when there is nothing to do. */
export function schedule(context: WriteContext, action: PlannedAction, plan: (planning: Planning) => Promise<Uint8Array | undefined>): Promise<string | undefined> {
  return enter(context, async ({ storage, timeline, settings }) => {
    const { config } = timeline;
    const [snapshot, definitions] = await Promise.all([Snapshot.at(timeline, { signal: context.signal }), IndexDefinitions.load(storage, config, context.signal)]);
    const contents = await plan({ snapshot, settings, definitions });
    if (!contents) {return undefined;}
    const instant = nextInstant(config.zone, timeline.latestTime);
    await new TimelineWriter(storage, config).request(instant, action, contents);
    return instant;
  });
}

/** @internal Plans that wait on the timeline, oldest first. */
export function pendingPlans(timeline: Timeline, action: PlannedAction): StoredInstant[] {
  return timeline.of(action).filter(({ state }) => state !== 'completed');
}

/** @internal What carrying out a plan came to. */
export interface PlanResult {
  readonly draft: Draft;
  readonly completion: Completion;
}

/**
 * @internal Carries out a plan. Does nothing when another writer is at it, or did it already. A plan that fails stays on the timeline
 * if `keepsPlan` is set.
 */
export async function runPlan(
  context: WriteContext, action: PlannedAction, time: string, work: (transaction: Transaction, plan: unknown) => Promise<PlanResult>, keepsPlan: boolean,
): Promise<boolean> {
  const { signal } = context;
  const begun = await enter(context, async (opened): Promise<Begun | undefined> => {
    const { storage, timeline, settings } = opened;
    const pending = pendingPlans(timeline, action).find((instant) => instant.time === time);
    if (!pending) {return undefined;}
    const writer = new TimelineWriter(storage, timeline.config);
    if (pending.state === 'inflight') {
      if (!await isAbandoned(storage, pending, settings)) {return undefined;}
      await removeWrites(writer, { time, action, requests: await writtenFiles(storage, pending) });
      await writer.withdraw(time, action);
      await removeMarkers(storage, time);
    } else if (await hasLiveWriter(storage, time, settings)) {return undefined;}
    const heartbeat = await Heartbeat.start(storage, time, settings);
    try {await writer.start(time, action);} catch (error) {
      await heartbeat.stop();
      throw error;
    }
    return { ...opened, instant: time, action, heartbeat };
  });
  if (!begun) {return false;}
  const transaction = await transactionOf(begun, keepsPlan, signal);
  return conclude(transaction, async () => {
    const plan = await requestedDetails(begun.timeline, { time, action, state: 'requested', fileName: '' }, signal);
    const { draft, completion } = await work(transaction, plan);
    await publish(context, transaction, draft, completion);
    return true;
  }, keepsPlan);
}
