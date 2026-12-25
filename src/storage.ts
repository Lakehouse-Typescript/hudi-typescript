import { HudiError, invalid } from './errors.js';
import { mapParallel } from './parallel.js';

/** One direct child of a folder. */
export interface StorageEntry {
  readonly name: string;
  readonly directory: boolean;
  /** Bytes. Zero for a folder. */
  readonly size: number;
  /** Epoch milliseconds, when the storage knows it. */
  readonly modifiedAt?: number;
}

/** Bytes from `start` up to, but not including, `end`. */
export interface ByteRange {
  readonly start: number;
  readonly end: number;
}

export interface StorageStat {
  readonly size: number;
  readonly modifiedAt?: number;
}

/** A file's contents together with the storage's version tag of exactly those contents. */
export interface VersionedContents {
  readonly contents: Uint8Array;
  readonly version: string;
}

/**
 * Where a table lives. Keys are slash-separated paths relative to the table's base path, without a leading slash and
 * without URL encoding: a partition folder named `city=a%2Fb` has exactly that key.
 *
 * Reading needs `location`, `list`, `read` and `stat`. Writing also needs `create`, `replace` and `remove`.
 */
export interface HudiStorage {
  /** The base path as a URI or absolute path, such as `s3://bucket/trips` or `/data/trips`. */
  readonly location: string;
  /** Direct children of a folder, in any order. A missing folder has no children. */
  list(directory: string, signal?: AbortSignal): Promise<readonly StorageEntry[]>;
  /** Rejects with `FILE_NOT_FOUND` for a missing file. A range past the end returns the bytes that exist. */
  read(key: string, range?: ByteRange, signal?: AbortSignal): Promise<Uint8Array>;
  /** Undefined for a missing file. */
  stat(key: string, signal?: AbortSignal): Promise<StorageStat | undefined>;
  /** Publishes a complete file, or returns false and changes nothing when the key exists. Must be atomic. */
  create?(key: string, contents: Uint8Array, signal?: AbortSignal): Promise<boolean>;
  /** Publishes a complete file in place of any earlier one. Must be atomic for readers. */
  replace?(key: string, contents: Uint8Array, signal?: AbortSignal): Promise<void>;
  /** Removes a file. A missing file is not an error. */
  remove?(key: string, signal?: AbortSignal): Promise<void>;
  /** Removes many files at once where the storage can. A missing file is not an error. */
  removeMany?(keys: readonly string[], signal?: AbortSignal): Promise<void>;
  /** Removes a folder and everything below it. A missing folder is not an error. */
  removeDirectory?(directory: string, signal?: AbortSignal): Promise<void>;
  /**
   * The same kind of storage for another folder. Tables that were bootstrapped have rows in the files they were made from,
   * which can be anywhere.
   */
  at?(location: string): HudiStorage;
  /** Reads a file with its version tag, for {@link HudiStorage.replaceVersion}. Undefined for a missing file. */
  readVersioned?(key: string, signal?: AbortSignal): Promise<VersionedContents | undefined>;
  /**
   * Writes only if the file still has `version`, or does not exist when `version` is undefined. Returns the new version
   * tag, or undefined when another writer got there first. Storage-based locks need it.
   */
  replaceVersion?(
    key: string, contents: Uint8Array, version: string | undefined, signal?: AbortSignal,
  ): Promise<string | undefined>;
}

/** Where a table is: a folder, a `file:` URL, or a storage such as `new S3Storage(…)`. */
export type TableLocation = string | URL | HudiStorage;

/** @internal Storage whose write methods are known to be there. */
export type WritableStorage = HudiStorage & Required<Pick<HudiStorage, 'create' | 'replace' | 'remove'>>;

/** @internal */
export function requireWritable(storage: HudiStorage): WritableStorage {
  if (!storage.create || !storage.replace || !storage.remove) {
    throw new HudiError('INVALID_OPERATION', `The storage of ${storage.location} is read-only`);
  }
  return storage as WritableStorage;
}

/** @internal Rejects keys that could leave the table folder. */
export function checkKey(key: string): string {
  if (key.startsWith('/') || key.includes('\0') || key.split('/').some((part) => part === '..' || part === '.')) {
    throw invalid(`Invalid storage key: ${JSON.stringify(key)}`);
  }
  return key;
}

/** @internal Removes many files, whether they exist or not. */
export async function removeFiles(storage: WritableStorage, keys: readonly string[], signal?: AbortSignal, onRemoved?: (count: number) => void): Promise<void> {
  const size = 1000;
  for (let start = 0; start < keys.length; start += size) {
    signal?.throwIfAborted();
    const batch = keys.slice(start, start + size);
    if (storage.removeMany) {await storage.removeMany(batch, signal);} else {await mapParallel(batch, 32, (key) => storage.remove(key, signal));}
    onRemoved?.(start + batch.length);
  }
}

/** @internal All files in a folder and its subfolders, by their path in it. */
export async function walkFiles(storage: HudiStorage, folder: string, signal?: AbortSignal, prefix = ''): Promise<string[]> {
  const entries = await storage.list(joinKey(folder, prefix), signal);
  const files = await mapParallel(entries, 16, async ({ name, directory }) =>
    directory ? walkFiles(storage, folder, signal, joinKey(prefix, name)) : [joinKey(prefix, name)]);
  return files.flat();
}

/** @internal Removes a folder with everything in it. */
export async function removeFolder(storage: WritableStorage, folder: string, signal?: AbortSignal): Promise<void> {
  if (storage.removeDirectory) {await storage.removeDirectory(folder, signal); return;}
  await removeFiles(storage, (await walkFiles(storage, folder, signal)).map((file) => joinKey(folder, file)), signal);
}

/** @internal Joins key parts and skips empty ones. */
export function joinKey(...parts: readonly string[]): string {
  return parts.filter((part) => part !== '').join('/');
}

/** @internal */
export function notFound(key: string, cause?: unknown): HudiError<'FILE_NOT_FOUND'> {
  return new HudiError('FILE_NOT_FOUND', `File not found: ${key}`, cause === undefined ? undefined : { cause });
}

/** @internal Reads a file, or returns undefined when it does not exist. */
export async function readIfExists(
  storage: HudiStorage, key: string, signal?: AbortSignal,
): Promise<Uint8Array | undefined> {
  try {
    return await storage.read(key, undefined, signal);
  } catch (error) {
    if (error instanceof HudiError && error.code === 'FILE_NOT_FOUND') {return undefined;}
    throw error;
  }
}
