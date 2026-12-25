import { joinKey } from './storage.js';
import type { ByteRange, HudiStorage } from './storage.js';

/** @internal A folder of a storage as a storage of its own, such as the metadata table inside a table. */
export function subStorage(storage: HudiStorage, folder: string): HudiStorage {
  return relay(storage, `${storage.location.replace(/\/$/u, '')}/${folder}`, (name) => joinKey(folder, name));
}

/** @internal The storage of a table whose source files have moved since it was bootstrapped from them. */
export function withSource(storage: HudiStorage, source: HudiStorage): HudiStorage {
  return { ...relay(storage, storage.location, (name) => name), at: () => source };
}

function relay(storage: HudiStorage, location: string, key: (name: string) => string): HudiStorage {
  const { create, replace, remove, removeMany, removeDirectory, readVersioned, replaceVersion } = storage;
  return {
    location,
    list: (directory, signal) => storage.list(key(directory), signal),
    read: (name, range?: ByteRange, signal?: AbortSignal) => storage.read(key(name), range, signal),
    stat: (name, signal) => storage.stat(key(name), signal),
    ...(create && { create: (name, contents, signal) => create.call(storage, key(name), contents, signal) }),
    ...(replace && { replace: (name, contents, signal) => replace.call(storage, key(name), contents, signal) }),
    ...(remove && { remove: (name, signal) => remove.call(storage, key(name), signal) }),
    ...(removeMany && { removeMany: (names, signal) => removeMany.call(storage, names.map(key), signal) }),
    ...(removeDirectory && { removeDirectory: (directory, signal) => removeDirectory.call(storage, key(directory), signal) }),
    ...(readVersioned && { readVersioned: (name, signal) => readVersioned.call(storage, key(name), signal) }),
    ...(replaceVersion && {
      replaceVersion: (name, contents, version, signal) => replaceVersion.call(storage, key(name), contents, version, signal),
    }),
  };
}
