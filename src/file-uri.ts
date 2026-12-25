import { corrupt } from './errors.js';
import type { HudiStorage } from './storage.js';

/** @internal The address of a file of the table, as Hudi writes it into plans. */
export function fileUri({ location }: Pick<HudiStorage, 'location'>, path: string): string {
  return `${location.startsWith('/') ? 'file:' : ''}${location.replace(/\/$/, '')}/${path}`;
}

/** The path without scheme and host, whose names differ between engines: `s3://a/b`, `s3a://a/b`, `abfss://a@host/b`. */
function pathOf(uri: string): string {
  const match = /^[a-z][a-z0-9+.-]*:(?:\/\/[^/]*)?(\/.*)$/iu.exec(uri);
  return match ? match[1] as string : uri;
}

function decoded(path: string): string {
  try {return decodeURIComponent(path);} catch {return path;}
}

/** @internal The path below the table of a file that a plan names by its address. */
export function relativePath({ location }: Pick<HudiStorage, 'location'>, uri: string): string {
  const path = pathOf(uri);
  if (path === uri && !path.startsWith('/')) {return path;}
  const base = `${pathOf(location).replace(/\/+$/u, '')}/`;
  if (path.startsWith(base)) {return path.slice(base.length);}
  if (path.startsWith(decoded(base))) {return path.slice(decoded(base).length);}
  throw corrupt(`${uri} is not a file of the table at ${location}`);
}
