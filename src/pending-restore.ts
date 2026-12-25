import { requestedDetails } from './commit-metadata.js';
import { isAction } from './instant.js';
import type { StoredInstant } from './instant.js';
import { isRecord } from './text.js';
import type { Timeline } from './timeline.js';

/** @internal An instant that a restore takes back. */
export type Undone = Pick<StoredInstant, 'time' | 'action'>;

/** @internal What a restore is about to do. */
export interface RestorePlan {
  /** The last commit that stays. */
  readonly target: string;
  /** Newest first. */
  readonly undone: readonly Undone[];
}

/** @internal A restore that began and did not come to its end. */
export function pendingRestore(timeline: Timeline): StoredInstant | undefined {
  return timeline.of('restore').find(({ state }) => state !== 'completed');
}

/** @internal Undefined if there is no plan, or one that was cut short by a writer that died. */
export async function restorePlan(timeline: Timeline, restore: StoredInstant, signal?: AbortSignal): Promise<RestorePlan | undefined> {
  const details = await requestedDetails(timeline, restore, signal).catch(() => undefined);
  if (!isRecord(details) || typeof details.savepointToRestoreTimestamp !== 'string' || !Array.isArray(details.instantsToRollback)) {return undefined;}
  const undone = details.instantsToRollback.filter(isRecord).flatMap(({ commitTime, action }) =>
    typeof commitTime === 'string' && typeof action === 'string' && isAction(action) ? [{ time: commitTime, action }] : []);
  return { target: details.savepointToRestoreTimestamp, undone };
}

/**
 * @internal The timeline as readers should see it while a restore takes commits back one by one, which is without all of them.
 * The states in between can lack files that were cleaned. Undefined when no restore is at work.
 */
export async function afterRestore(timeline: Timeline, signal?: AbortSignal): Promise<Timeline | undefined> {
  const restore = pendingRestore(timeline);
  if (restore?.state !== 'inflight') {return undefined;}
  const plan = await restorePlan(timeline, restore, signal);
  return plan && timeline.without(new Set(plan.undone.map(({ time }) => time)));
}
