import { parseInstantTime } from './instant.js';
import type { StoredInstant } from './instant.js';
import { isGone, processTag } from './process-tag.js';
import type { Settings } from './settings.js';
import { readIfExists } from './storage.js';
import type { WritableStorage } from './storage.js';
import { decodeUtf8, encodeUtf8 } from './text.js';

/** @internal */
export const HEARTBEAT_FOLDER = '.hoodie/.heartbeat';

const path = (instant: string): string => `${HEARTBEAT_FOLDER}/${instant}`;

function timing(settings: Settings): { readonly interval: number; readonly expiry: number } {
  const interval = settings.number('hoodie.client.heartbeat.interval_in_ms', 60_000, 1000);
  return { interval, expiry: interval * settings.number('hoodie.client.heartbeat.tolerable.misses', 10, 1) };
}

/** @internal Whether something is so old that the writer it belongs to would have shown itself again. */
export function isStale(modifiedAt: number | undefined, settings: Settings): boolean {
  return modifiedAt !== undefined && Date.now() - modifiedAt > timing(settings).expiry;
}

/** @internal Tells other writers that a write is still going on. */
export class Heartbeat {
  private last = Date.now();
  private pending: Promise<void> = Promise.resolve();
  private readonly timer: NodeJS.Timeout;

  private constructor(private readonly storage: WritableStorage, private readonly instant: string, private readonly expiry: number, interval: number) {
    this.timer = setInterval(() => {this.pending = this.beat();}, Math.min(interval, expiry / 2));
    this.timer.unref();
  }

  static async start(storage: WritableStorage, instant: string, settings: Settings): Promise<Heartbeat> {
    const { interval, expiry } = timing(settings);
    await storage.replace(path(instant), encodeUtf8(processTag()));
    return new Heartbeat(storage, instant, expiry, interval);
  }

  private async beat(): Promise<void> {
    const now = Date.now();
    try {
      await this.storage.replace(path(this.instant), encodeUtf8(processTag()));
      this.last = now;
    } catch {/* The next beat tries again. */}
  }

  /** Whether other writers may have taken this write for a failed one. */
  get isExpired(): boolean {return Date.now() - this.last > this.expiry;}

  async stop(): Promise<void> {
    clearInterval(this.timer);
    await this.pending;
    await this.storage.remove(path(this.instant)).catch(() => undefined);
  }
}

/** @internal Whether a writer works on an instant. Undefined if none ever left a sign. */
export async function hasLiveWriter(storage: WritableStorage, time: string, settings: Settings): Promise<boolean | undefined> {
  const beat = await storage.stat(path(time));
  if (!beat) {return undefined;}
  if (isStale(beat.modifiedAt, settings)) {return false;}
  const contents = beat.size > 0 ? await readIfExists(storage, path(time)) : undefined;
  return contents === undefined || !isGone(decodeUtf8(contents));
}

/** @internal Whether the writer of a pending instant is gone. One without a heartbeat gets as much time as a silent one. */
export async function isAbandoned(storage: WritableStorage, { time }: Pick<StoredInstant, 'time'>, settings: Settings): Promise<boolean> {
  const isLive = await hasLiveWriter(storage, time, settings);
  if (isLive !== undefined) {return !isLive;}
  const started = parseInstantTime(time, settings.config.zone);
  return !started || isStale(started.getTime(), settings);
}

/** @internal */
export async function removeHeartbeat(storage: WritableStorage, instant: string): Promise<void> {
  await storage.remove(path(instant)).catch(() => undefined);
}
