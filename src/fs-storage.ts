import { createHash, randomUUID } from 'node:crypto';
import { link, lstat, mkdir, open, readdir, rename, rm, stat, unlink } from 'node:fs/promises';
import { basename, dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { HudiError, hasErrorCode, invalid } from './errors.js';
import { checkKey, notFound } from './storage.js';
import type { ByteRange, HudiStorage, StorageEntry, StorageStat, VersionedContents } from './storage.js';

export interface FileStorageOptions {
  /** Flush every file and its folder to disk before a write counts as done. Defaults to true. */
  readonly syncWrites?: boolean;
}

const STAT_BATCH = 64;

/** A table in a local folder. */
export class FileStorage implements HudiStorage {
  readonly location: string;
  readonly #syncWrites: boolean;

  constructor(location: string | URL, options: FileStorageOptions = {}) {
    const text = String(location);
    if (text === '') {throw invalid('The table path must not be empty');}
    const scheme = /^([a-z][a-z\d+.-]+):/i.exec(text)?.[1]?.toLowerCase();
    if (scheme !== undefined && scheme !== 'file') {
      throw invalid(`FileStorage takes a folder path or a file URL, not ${scheme}://`);
    }
    this.location = resolve(scheme === 'file' ? fileURLToPath(text.replace(/^file:\/(?!\/)/i, 'file:///')) : text);
    this.#syncWrites = options.syncWrites ?? true;
  }

  at(location: string): FileStorage {
    return new FileStorage(location, { syncWrites: this.#syncWrites });
  }

  #path(key: string): string {
    return key === '' ? this.location : resolve(this.location, checkKey(key));
  }

  async list(directory: string): Promise<readonly StorageEntry[]> {
    const path = this.#path(directory);
    let children;
    try {
      children = await readdir(path, { withFileTypes: true });
    } catch (error) {
      if (hasErrorCode(error, 'ENOENT', 'ENOTDIR')) {return [];}
      throw ioFailure(error, directory);
    }
    const entries: StorageEntry[] = [];
    const files: string[] = [];
    for (const child of children) {
      if (child.isDirectory()) {entries.push({ name: child.name, directory: true, size: 0 });} else {files.push(child.name);}
    }
    for (let start = 0; start < files.length; start += STAT_BATCH) {
      const batch = files.slice(start, start + STAT_BATCH);
      const stats = await Promise.all(batch.map((name) => stat(`${path}/${name}`).catch(() => undefined)));
      stats.forEach((info, index) => {
        if (info) {
          entries.push({
            name: batch[index]!, directory: info.isDirectory(), size: info.isDirectory() ? 0 : info.size, modifiedAt: info.mtimeMs,
          });
        }
      });
    }
    return entries;
  }

  async read(key: string, range?: ByteRange, signal?: AbortSignal): Promise<Uint8Array> {
    signal?.throwIfAborted();
    try {
      const file = await open(this.#path(key), 'r');
      try {
        const info = await file.stat();
        if (info.isDirectory()) {throw notFound(key);}
        const { size } = info;
        const start = Math.min(range?.start ?? 0, size);
        const end = Math.min(range?.end ?? size, size);
        const bytes = new Uint8Array(Math.max(0, end - start));
        let filled = 0;
        while (filled < bytes.length) {
          signal?.throwIfAborted();
          const { bytesRead } = await file.read(bytes, filled, Math.min(bytes.length - filled, 1 << 30), start + filled);
          if (bytesRead === 0) {return bytes.subarray(0, filled);}
          filled += bytesRead;
        }
        return bytes;
      } finally {
        await file.close();
      }
    } catch (error) {
      signal?.throwIfAborted();
      if (error instanceof HudiError) {throw error;}
      if (hasErrorCode(error, 'ENOENT', 'ENOTDIR', 'EISDIR')) {throw notFound(key, error);}
      throw ioFailure(error, key);
    }
  }

  async stat(key: string): Promise<StorageStat | undefined> {
    try {
      const info = await stat(this.#path(key));
      return info.isDirectory() ? undefined : { size: info.size, modifiedAt: info.mtimeMs };
    } catch (error) {
      if (hasErrorCode(error, 'ENOENT', 'ENOTDIR')) {return undefined;}
      throw ioFailure(error, key);
    }
  }

  async create(key: string, contents: Uint8Array): Promise<boolean> {
    const path = this.#path(key);
    const temporary = await this.#writeTemporary(path, contents);
    await removeChecksum(path);
    try {
      await link(temporary, path);
    } catch (error) {
      if (hasErrorCode(error, 'EEXIST')) {return false;}
      throw ioFailure(error, key);
    } finally {
      await unlink(temporary).catch(() => undefined);
    }
    await this.#syncDirectory(dirname(path));
    return true;
  }

  async replace(key: string, contents: Uint8Array): Promise<void> {
    const path = this.#path(key);
    const temporary = await this.#writeTemporary(path, contents);
    await removeChecksum(path);
    try {
      await rename(temporary, path);
    } catch (error) {
      await unlink(temporary).catch(() => undefined);
      throw ioFailure(error, key);
    }
    await this.#syncDirectory(dirname(path));
  }

  async remove(key: string): Promise<void> {
    const path = this.#path(key);
    await removeChecksum(path);
    try {
      await unlink(path);
    } catch (error) {
      if (!hasErrorCode(error, 'ENOENT', 'ENOTDIR')) {throw ioFailure(error, key);}
    }
  }

  async removeMany(keys: readonly string[]): Promise<void> {
    for (let start = 0; start < keys.length; start += STAT_BATCH) {
      await Promise.all(keys.slice(start, start + STAT_BATCH).map((key) => this.remove(key)));
    }
  }

  async removeDirectory(directory: string): Promise<void> {
    const path = this.#path(directory);
    if (path === this.location) {throw invalid('The base path of a table cannot be removed');}
    const info = await lstat(path).catch(() => undefined);
    if (info?.isDirectory()) {await rm(path, { recursive: true, force: true });}
  }

  async readVersioned(key: string): Promise<VersionedContents | undefined> {
    try {
      const contents = await this.read(key);
      return { contents, version: contentVersion(contents) };
    } catch (error) {
      if (error instanceof HudiError && error.code === 'FILE_NOT_FOUND') {return undefined;}
      throw error;
    }
  }

  async replaceVersion(key: string, contents: Uint8Array, version: string | undefined): Promise<string | undefined> {
    // Creating a file is atomic, so one guard file per key turns read, compare and write into one step.
    const guard = `${key}.guard`;
    const own = new TextEncoder().encode(randomUUID());
    const deadline = Date.now() + 5_000;
    while (!await this.create(guard, own)) {
      await this.#breakGuard(guard);
      if (Date.now() > deadline) {return undefined;}
      await new Promise((wake) => {setTimeout(wake, 5);});
    }
    const holdsGuard = async (): Promise<boolean> => contentVersion(own) === (await this.readVersioned(guard))?.version;
    try {
      const current = await this.readVersioned(key);
      if (current?.version !== version || !await holdsGuard()) {return undefined;}
      await this.replace(key, contents);
      return contentVersion(contents);
    } finally {
      if (await holdsGuard()) {await this.remove(guard);}
    }
  }

  /** Takes away the guard of a process that died. Renaming makes sure that it is still the same guard. */
  async #breakGuard(guard: string): Promise<void> {
    const path = this.#path(guard);
    const old = await stat(path).catch(() => undefined);
    if (!old || Date.now() - old.mtimeMs < 2_000) {return;}
    const taken = `${path}.${randomUUID()}.tmp`;
    try {
      await rename(path, taken);
      if ((await stat(taken)).ino !== old.ino) {await link(taken, path).catch(() => undefined);}
      await unlink(taken);
    } catch (error) {
      if (!hasErrorCode(error, 'ENOENT')) {throw ioFailure(error, guard);}
    }
  }

  async #writeTemporary(path: string, contents: Uint8Array): Promise<string> {
    const temporary = `${dirname(path)}/.hudi-${randomUUID()}.tmp`;
    try {
      const file = await open(temporary, 'wx').catch(async (error: unknown) => {
        if (!hasErrorCode(error, 'ENOENT')) {throw error;}
        await mkdir(dirname(path), { recursive: true });
        return open(temporary, 'wx');
      });
      try {
        await file.writeFile(contents);
        if (this.#syncWrites) {await file.datasync();}
      } finally {
        await file.close();
      }
      return temporary;
    } catch (error) {
      await unlink(temporary).catch(() => undefined);
      throw ioFailure(error, path);
    }
  }

  async #syncDirectory(directory: string): Promise<void> {
    if (!this.#syncWrites || process.platform === 'win32') {return;}
    const handle = await open(directory, 'r');
    try {
      await handle.sync();
    } finally {
      await handle.close();
    }
  }
}

/** Hadoop writes a checksum next to each local file, and rejects a file that no longer has the same one. */
async function removeChecksum(path: string): Promise<void> {
  await unlink(`${dirname(path)}/.${basename(path)}.crc`).catch(() => undefined);
}

function contentVersion(contents: Uint8Array): string {
  return createHash('sha256').update(contents).digest('hex');
}

function ioFailure(error: unknown, key: string): Error {
  if (error instanceof HudiError) {return error;}
  const reason = error instanceof Error ? error.message : String(error);
  return new HudiError('IO_FAILURE', `Storage request for ${key || 'the table folder'} failed: ${reason}`, { cause: error });
}
