import { UnsupportedHudiFeatureError } from './errors.js';
import { javaHash } from './hash.js';
import type { Settings } from './settings.js';

/** The values that a record key is made of, as far as they belong to the wanted columns. Follows Java step by step. */
function keyParts(key: string, wanted: ReadonlySet<string>): (string | null)[] {
  if (!key.includes(',') || !key.includes(':')) {return [key];}
  const parts: (string | null)[] = [];
  let position = 0;
  while (position < key.length) {
    const colon = key.indexOf(':', position);
    if (colon < 0) {break;}
    const name = key.slice(position, colon);
    let next = key.indexOf(':', colon + 1);
    let comma = next < 0 ? -1 : key.lastIndexOf(',', next);
    // A value can contain colons, so the next name starts after the last comma before one of them.
    while (comma < colon && next > 0) {
      next = key.indexOf(':', next + 1);
      comma = next < 0 ? -1 : key.lastIndexOf(',', next);
    }
    const end = comma > colon ? comma : key.length;
    if (wanted.size === 0 || wanted.has(name)) {
      const value = key.slice(colon + 1, end);
      parts.push(value === '__null__' ? null : value === '__empty__' ? '' : value);
    }
    position = end + 1;
  }
  return parts.length > 0 ? parts : [key];
}

/** Java's `List.hashCode`, without its sign. */
function listHash(parts: readonly (string | null)[]): number {
  let hash = 1;
  for (const part of parts) {hash = Math.imul(31, hash) + (part === null ? 0 : javaHash(part)) | 0;}
  return hash & 0x7fffffff;
}

/** @internal Spreads the keys of each partition over a fixed number of file groups. */
export class BucketIndex {
  private readonly fields: ReadonlySet<string>;
  readonly buckets: number;

  constructor(settings: Settings) {
    const engine = (settings.get('hoodie.index.bucket.engine') ?? 'SIMPLE').toUpperCase();
    if (engine !== 'SIMPLE') {throw new UnsupportedHudiFeatureError(`Writes to tables with hoodie.index.bucket.engine=${engine} are left to Hudi`);}
    if (settings.get('hoodie.bucket.index.partition.expressions')) {
      throw new UnsupportedHudiFeatureError('Writes to tables with hoodie.bucket.index.partition.expressions are left to Hudi');
    }
    this.buckets = settings.number('hoodie.bucket.index.num.buckets', 256, 1);
    this.fields = new Set((settings.get('hoodie.bucket.index.hash.field') ?? '').split(',').map((name) => name.trim()).filter((name) => name !== ''));
  }

  bucketOf(key: string): number {
    return listHash(keyParts(key, this.fields)) % this.buckets;
  }

  /** The bucket of a file group. Undefined for one that no bucket index made. */
  static bucketOfGroup(fileId: string): number | undefined {
    return /^\d{8}-/u.test(fileId) ? Number(fileId.slice(0, 8)) : undefined;
  }

  /** Whether all file groups have the names that a bucket index gives them. */
  static made(groups: readonly { readonly fileId: string }[]): boolean {
    return groups.length > 0 && groups.every(({ fileId }) => /^0000\d{4}-/u.test(fileId));
  }

  static prefix(bucket: number): string {
    return String(bucket).padStart(8, '0');
  }
}
