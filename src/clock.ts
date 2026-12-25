import { formatInstant, parseInstantTime, shiftInstant } from './instant.js';
import type { TimelineZone } from './instant.js';

let last = 0;

/** @internal A new instant time, later than every other this process made and later than `after`. */
export function nextInstant(zone: TimelineZone, after = ''): string {
  let ms = Math.max(Date.now(), last + 1);
  const other = after === '' ? undefined : parseInstantTime(after, zone)?.getTime();
  if (other !== undefined && other >= ms) {ms = other + 1;}
  last = ms;
  const time = formatInstant(new Date(ms), zone);
  // Local clocks go back an hour in autumn.
  return time > after ? time : shiftInstant(after, 1, zone);
}

/** @internal Waits, unless the signal ends the wait. */
export function sleep(ms: number, signal?: AbortSignal): Promise<void> {
  signal?.throwIfAborted();
  return new Promise((resolve, reject) => {
    const stop = (): void => {
      clearTimeout(timer);
      reject(signal?.reason as Error);
    };
    const timer = setTimeout(() => {
      signal?.removeEventListener('abort', stop);
      resolve();
    }, ms);
    signal?.addEventListener('abort', stop, { once: true });
  });
}
