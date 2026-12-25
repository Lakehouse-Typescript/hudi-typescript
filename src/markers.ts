import { readIfExists } from './storage.js';
import type { WritableStorage } from './storage.js';
import { decodeUtf8, encodeUtf8 } from './text.js';

/** @internal A file that a write is about to create. `path` is relative to the table. */
export interface Marker {
  readonly path: string;
  readonly kind: 'CREATE' | 'MERGE' | 'APPEND';
}

const folder = (instant: string): string => `.hoodie/.temp/${instant}`;

/** @internal Lists a write's files before they exist, so that a failed write can be cleaned up. */
export class Markers {
  private count = 0;

  constructor(private readonly storage: WritableStorage, private readonly instant: string) {}

  async add(markers: readonly Marker[]): Promise<void> {
    if (markers.length === 0) {return;}
    const lines = markers.map(({ path, kind }) => `${path}.marker.${kind}\n`).join('');
    const index = this.count++;
    const writes = [this.storage.replace(`${folder(this.instant)}/MARKERS${index}`, encodeUtf8(lines))];
    if (index === 0) {writes.push(this.storage.replace(`${folder(this.instant)}/MARKERS.type`, encodeUtf8('TIMELINE_SERVER_BASED')));}
    await Promise.all(writes);
  }
}

async function walk(storage: WritableStorage, directory: string, prefix = ''): Promise<string[]> {
  const files: string[] = [];
  for (const { name, directory: isFolder } of await storage.list(prefix ? `${directory}/${prefix}` : directory)) {
    const path = prefix ? `${prefix}/${name}` : name;
    if (isFolder) {files.push(...await walk(storage, directory, path));} else {files.push(path);}
  }
  return files;
}

/** @internal The files that a write announced. Undefined when it left no list. */
export async function readMarkers(storage: WritableStorage, instant: string): Promise<Marker[] | undefined> {
  const directory = folder(instant);
  const files = await walk(storage, directory);
  if (files.length === 0) {return undefined;}
  const listed = files.filter((name) => /^MARKERS\d+$/u.test(name));
  const names = files.filter((name) => name.includes('.marker.'));
  for (const file of listed) {names.push(...decodeUtf8(await readIfExists(storage, `${directory}/${file}`) ?? new Uint8Array()).split('\n'));}
  const markers = new Map<string, Marker>();
  for (const name of names) {
    const match = /^(.+)\.marker\.(CREATE|MERGE|APPEND)$/u.exec(name.trim());
    if (match) {markers.set(match[1] as string, { path: match[1] as string, kind: match[2] as Marker['kind'] });}
  }
  return [...markers.values()];
}

/** @internal */
export async function removeMarkers(storage: WritableStorage, instant: string): Promise<void> {
  try {
    if (storage.removeDirectory) {await storage.removeDirectory(folder(instant)); return;}
    for (const file of await walk(storage, folder(instant))) {await storage.remove(`${folder(instant)}/${file}`);}
  } catch {/* Leftover markers do no harm: cleaning takes them away. */}
}
