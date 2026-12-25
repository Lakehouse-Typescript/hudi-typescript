import { randomUUID } from 'node:crypto';
import { sleep } from './clock.js';
import { HudiError, UnsupportedHudiFeatureError } from './errors.js';
import { isGone, processTag } from './process-tag.js';
import type { Settings } from './settings.js';
import { joinKey } from './storage.js';
import type { HudiStorage, WritableStorage } from './storage.js';
import { decodeUtf8, encodeUtf8, isRecord } from './text.js';

/** A lock that a writer holds. */
export interface HudiLock {
  /** False once the lock may have gone to another writer, for example after a long pause. */
  isHeld(): boolean;
  release(): Promise<void>;
}

/** Hands out the lock of a table. At most one writer holds it at a time. */
export interface HudiLockProvider {
  /** Waits for the lock. Rejects with `LOCK_TIMEOUT` when others hold it for too long. */
  acquire(options: { readonly location: string; readonly signal?: AbortSignal | undefined }): Promise<HudiLock>;
}

const queues = new Map<string, Promise<void>>();

/** Waits for the other writers in this process. */
async function enterQueue(location: string, signal?: AbortSignal): Promise<() => void> {
  const before = queues.get(location) ?? Promise.resolve();
  let leave = (): void => undefined;
  const turn = new Promise<void>((resolve) => {leave = resolve;});
  const own = before.then(() => turn);
  queues.set(location, own);
  void own.then(() => {if (queues.get(location) === own) {queues.delete(location);}});
  if (signal) {
    let stop = (): void => undefined;
    const aborted = new Promise<never>((_, reject) => {
      stop = () => {reject(signal.reason as Error);};
      if (signal.aborted) {stop();} else {signal.addEventListener('abort', stop, { once: true });}
    });
    try {
      await Promise.race([before, aborted]);
    } catch (error) {
      leave();
      throw error;
    } finally {
      signal.removeEventListener('abort', stop);
    }
  } else {await before;}
  return leave;
}

/** Keeps writers of one process apart. For tables that no other process writes to. */
export class InProcessLockProvider implements HudiLockProvider {
  async acquire({ location, signal }: { readonly location: string; readonly signal?: AbortSignal | undefined }): Promise<HudiLock> {
    const leave = await enterQueue(location, signal);
    let held = true;
    return {
      isHeld: () => held,
      release() {
        held = false;
        leave();
        return Promise.resolve();
      },
    };
  }
}

interface Waiting {
  readonly wait: number;
  readonly signal?: AbortSignal | undefined;
}

async function poll<Result>(location: string, { wait, signal }: Waiting, attempt: () => Promise<Result | undefined>): Promise<Result> {
  const deadline = performance.now() + wait;
  for (let pause = 10; ; pause = Math.min(pause * 1.6, 2000)) {
    signal?.throwIfAborted();
    const result = await attempt();
    if (result !== undefined) {return result;}
    if (performance.now() >= deadline) {throw new HudiError('LOCK_TIMEOUT', `Other writers held the lock of ${location} for ${Math.round(wait / 1000)} s`);}
    await sleep(pause * (0.5 + Math.random()), signal);
  }
}

const LOCK_FILE = '.hoodie/.locks/table_lock.json';

interface LockFile {
  readonly expired: boolean;
  readonly validUntil: number;
  readonly owner: string;
}

function parseLock(bytes: Uint8Array): LockFile | undefined {
  try {
    const value: unknown = JSON.parse(decodeUtf8(bytes));
    if (isRecord(value) && typeof value.validUntil === 'number') {
      return { expired: value.expired === true, validUntil: value.validUntil, owner: String(value.owner) };
    }
  } catch {/* An unreadable lock belongs to nobody. */}
  return undefined;
}

const clockDrift = 500;

/** The lock file that Hudi's `StorageBasedLockProvider` uses, so writers on Spark and Flink share it. */
class StorageLock implements HudiLock {
  private readonly timer: NodeJS.Timeout;
  private pending: Promise<void> = Promise.resolve();
  private lost = false;

  constructor(
    private readonly storage: WritableStorage & Required<Pick<HudiStorage, 'replaceVersion' | 'readVersioned'>>,
    private readonly owner: string, private version: string, private validUntil: number, private readonly validity: number,
  ) {
    this.timer = setInterval(() => {this.pending = this.renew();}, validity / 6);
    this.timer.unref();
  }

  isHeld(): boolean {
    return !this.lost && Date.now() < this.validUntil - clockDrift;
  }

  private async renew(): Promise<void> {
    const validUntil = Date.now() + this.validity;
    try {
      const version = await this.storage.replaceVersion(LOCK_FILE, lockContents(false, validUntil, this.owner), this.version);
      if (version === undefined) {this.lost = true; return;}
      this.version = version;
      this.validUntil = validUntil;
    } catch {/* The next renewal tries again, and isHeld() turns false when none gets through. */}
  }

  async release(): Promise<void> {
    clearInterval(this.timer);
    await this.pending;
    if (this.lost) {return;}
    this.lost = true;
    // A lock that cannot be released runs out by itself.
    await this.storage.replaceVersion(LOCK_FILE, lockContents(true, this.validUntil, this.owner), this.version).catch(() => undefined);
  }
}

function lockContents(expired: boolean, validUntil: number, owner: string): Uint8Array {
  return encodeUtf8(JSON.stringify({ expired, validUntil, owner }));
}

async function acquireStorageLock(
  storage: WritableStorage & Required<Pick<HudiStorage, 'replaceVersion' | 'readVersioned'>>, validity: number, waiting: Waiting,
): Promise<HudiLock> {
  // The contents have to differ between any two writes, so each lock has an owner of its own.
  const owner = `${randomUUID()} ${processTag()}`;
  return poll(storage.location, waiting, async () => {
    const current = await storage.readVersioned(LOCK_FILE, waiting.signal);
    const lock = current && parseLock(current.contents);
    if (lock && !lock.expired && Date.now() <= lock.validUntil + clockDrift && !isGone(lock.owner.split(' ')[1])) {return undefined;}
    const validUntil = Date.now() + validity;
    const version = await storage.replaceVersion(LOCK_FILE, lockContents(false, validUntil, owner), current?.version, waiting.signal);
    return version === undefined ? undefined : new StorageLock(storage, owner, version, validUntil, validity);
  });
}

/** Hudi's `FileSystemBasedLockProvider`: a file that is there while someone holds the lock. */
async function acquireFileLock(storage: WritableStorage, file: string, expireMinutes: number, waiting: Waiting): Promise<HudiLock> {
  const contents = encodeUtf8(JSON.stringify({ lockCreateTime: new Date().toISOString(), lockThreadName: processTag() }));
  await poll(storage.location, waiting, async () => {
    if (await storage.create(file, contents, waiting.signal)) {return true;}
    const stat = await storage.stat(file, waiting.signal);
    if (expireMinutes > 0 && stat?.modifiedAt !== undefined && Date.now() - stat.modifiedAt > expireMinutes * 60_000) {await storage.remove(file);}
    return undefined;
  });
  let held = true;
  return {
    isHeld: () => held,
    async release() {
      held = false;
      await storage.remove(file);
    },
  };
}

function fileLockPath(storage: HudiStorage, settings: Settings): string {
  const folder = settings.get('hoodie.write.lock.filesystem.path');
  if (!folder) {return '.hoodie/lock';}
  const base = storage.location.replace(/\/$/u, '');
  if (!folder.startsWith(`${base}/`)) {throw new UnsupportedHudiFeatureError('hoodie.write.lock.filesystem.path has to be a folder of the table');}
  return joinKey(folder.slice(base.length + 1).replace(/\/$/u, ''), 'lock');
}

/** @internal Takes the lock of a table, the way the settings or the caller's own provider say. */
export async function acquireLock(
  storage: WritableStorage, settings: Settings, provider: HudiLockProvider | undefined, signal?: AbortSignal,
): Promise<HudiLock> {
  const { location } = storage;
  if (provider) {return provider.acquire({ location, signal });}
  const name = settings.get('hoodie.write.lock.provider')?.split('.').at(-1);
  const waiting = { wait: settings.number('hoodie.write.lock.wait_time_ms', 180_000), signal };
  const { replaceVersion, readVersioned } = storage;
  const leave = await enterQueue(location, signal);
  try {
    let lock: HudiLock | undefined;
    switch (name) {
      case undefined: case 'StorageBasedLockProvider': {
        if (replaceVersion && readVersioned) {
          const validity = settings.number('hoodie.write.lock.storage.validity.timeout.secs', 60, 10) * 1000;
          lock = await acquireStorageLock(storage as Parameters<typeof acquireStorageLock>[0], validity, waiting);
        } else if (name !== undefined) {throw new UnsupportedHudiFeatureError(`The storage of ${location} cannot keep a lock file`);}
        break;
      }
      case 'InProcessLockProvider': break;
      case 'FileSystemBasedLockProvider':
        lock = await acquireFileLock(storage, fileLockPath(storage, settings), settings.number('hoodie.write.lock.filesystem.expire', 0), waiting);
        break;
      default: throw new UnsupportedHudiFeatureError(`hoodie.write.lock.provider=${name} needs a lock provider of your own in the lock option`);
    }
    let held = true;
    return {
      isHeld: () => held && (lock?.isHeld() ?? true),
      async release() {
        if (!held) {return;}
        held = false;
        try {await lock?.release();} finally {leave();}
      },
    };
  } catch (error) {
    leave();
    throw error;
  }
}
