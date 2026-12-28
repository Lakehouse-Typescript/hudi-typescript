import { checkKey, notFound } from './storage.js';
import type { ByteRange, HudiStorage, StorageEntry, StorageStat, VersionedContents } from './storage.js';

/** A table held in memory, for tests and for tables fetched by other means. */
export class MemoryStorage implements HudiStorage {
  readonly #files = new Map<string, { contents: Uint8Array; modifiedAt: number; version: number }>();
  #versions = 0;

  constructor(readonly location = 'memory:/table', files: Iterable<readonly [string, Uint8Array]> = []) {
    for (const [key, contents] of files) {this.#put(key, contents);}
  }

  #put(key: string, contents: Uint8Array): string {
    const version = ++this.#versions;
    // Buffer.slice() would let the caller change the file under an existing version.
    this.#files.set(checkKey(key), { contents: new Uint8Array(contents), modifiedAt: Date.now(), version });
    return String(version);
  }

  /** Every key, sorted. */
  keys(): string[] {
    return [...this.#files.keys()].sort();
  }

  list(directory: string): Promise<readonly StorageEntry[]> {
    const prefix = directory === '' ? '' : `${directory}/`;
    const entries = new Map<string, StorageEntry>();
    for (const [key, file] of this.#files) {
      if (!key.startsWith(prefix)) {continue;}
      const rest = key.slice(prefix.length);
      const slash = rest.indexOf('/');
      const name = slash < 0 ? rest : rest.slice(0, slash);
      entries.set(name, slash < 0
        ? { name, directory: false, size: file.contents.length, modifiedAt: file.modifiedAt }
        : { name, directory: true, size: 0 });
    }
    return Promise.resolve([...entries.values()]);
  }

  read(key: string, range?: ByteRange): Promise<Uint8Array> {
    const file = this.#files.get(key);
    return file ? Promise.resolve(file.contents.slice(range?.start, range?.end)) : Promise.reject(notFound(key));
  }

  stat(key: string): Promise<StorageStat | undefined> {
    const file = this.#files.get(key);
    return Promise.resolve(file && { size: file.contents.length, modifiedAt: file.modifiedAt });
  }

  create(key: string, contents: Uint8Array): Promise<boolean> {
    if (this.#files.has(key)) {return Promise.resolve(false);}
    this.#put(key, contents);
    return Promise.resolve(true);
  }

  replace(key: string, contents: Uint8Array): Promise<void> {
    this.#put(key, contents);
    return Promise.resolve();
  }

  remove(key: string): Promise<void> {
    this.#files.delete(key);
    return Promise.resolve();
  }

  removeDirectory(directory: string): Promise<void> {
    for (const key of this.#files.keys()) {if (key.startsWith(`${directory}/`)) {this.#files.delete(key);}}
    return Promise.resolve();
  }

  readVersioned(key: string): Promise<VersionedContents | undefined> {
    const file = this.#files.get(key);
    return Promise.resolve(file && { contents: file.contents.slice(), version: String(file.version) });
  }

  replaceVersion(key: string, contents: Uint8Array, version: string | undefined): Promise<string | undefined> {
    const file = this.#files.get(key);
    return Promise.resolve((file && String(file.version)) === version ? this.#put(key, contents) : undefined);
  }
}
