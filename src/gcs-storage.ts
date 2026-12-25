import type { File, Storage, StorageOptions } from '@google-cloud/storage';
import { invalid } from './errors.js';
import {
  CONTENT_TYPE, CloudStorage, WRITE_ID_FIELD, collect, cutRange, locationOf, missingSdk, normalizePrefix,
  parseBucketUri, timeOf,
} from './cloud-storage-utils.js';
import type { ListedPage, ObjectDriver, RetryOptions } from './cloud-storage-utils.js';

/** How to reach Google Cloud Storage. Credentials come from the environment unless `client` or `config` has them. */
export interface GcsConnectionOptions extends RetryOptions {
  /**
   * An existing client. Create it with `retryOptions: { autoRetry: false }` to leave repeating requests to this
   * storage, since the client on its own repeats them for up to ten minutes.
   */
  readonly client?: Storage;
  /** Settings for the client that this storage creates when there is no `client`. */
  readonly config?: StorageOptions;
}

export interface GcsStorageOptions extends GcsConnectionOptions {
  readonly bucket: string;
  /** The table folder in the bucket. The bucket itself when left out. */
  readonly prefix?: string;
}

/**
 * A table in Google Cloud Storage. Object generations decide between concurrent writers.
 *
 * ```ts
 * new GcsStorage('gs://bucket/trips');
 * new GcsStorage({ client, bucket: 'bucket', prefix: 'trips' });
 * ```
 */
export class GcsStorage extends CloudStorage {
  readonly bucket: string;
  readonly #connection: GcsConnectionOptions;

  /** Takes a `gs://` location literally, without URL decoding. */
  constructor(location: string, options?: GcsConnectionOptions);
  constructor(options: GcsStorageOptions);
  constructor(from: string | GcsStorageOptions, connection: GcsConnectionOptions = {}) {
    const options = typeof from === 'string' ? connection : from;
    const { bucket, prefix } = typeof from === 'string'
      ? parseBucketUri(from, ['gs'])
      : { bucket: from.bucket, prefix: normalizePrefix(from.prefix) };
    if (!bucket) {throw invalid('Google Cloud Storage needs a bucket name');}
    super({ ...options, location: locationOf(`gs://${bucket}`, prefix), prefix, driver: gcsDriver(bucket, options) });
    this.bucket = bucket;
    this.#connection = options;
  }

  at(location: string): GcsStorage {
    return new GcsStorage(location, this.#connection);
  }
}

function gcsDriver(bucket: string, { client: existing, config }: GcsConnectionOptions): ObjectDriver {
  let connection: Promise<Storage> | undefined;
  const connect = (): Promise<Storage> => {
    connection ??= existing ? Promise.resolve(existing)
      : import('@google-cloud/storage').catch(missingSdk('@google-cloud/storage')).then((sdk) => new sdk.Storage({
        ...config, retryOptions: { autoRetry: false, ...config?.retryOptions },
      }));
    return connection;
  };
  const fileAt = async (key: string): Promise<File> => (await connect()).bucket(bucket).file(key);

  return {
    removeSize: 1,
    removeParallel: 32,

    async list(prefix, delimiter, pageToken): Promise<ListedPage> {
      const [files, next, answer] = await (await connect()).bucket(bucket).getFiles({
        prefix,
        autoPaginate: false,
        ...(delimiter === undefined ? {} : { delimiter }),
        ...(pageToken === undefined ? {} : { pageToken }),
      });
      return {
        objects: files.map(({ name, metadata }) => ({
          key: name, size: Number(metadata.size), modifiedAt: timeOf(metadata.updated),
        })),
        folders: prefixesOf(answer),
        next: next?.pageToken,
      };
    },

    async read(key, range, signal) {
      const file = await fileAt(key);
      const stream = file.createReadStream(range
        ? { start: range.start, ...(range.end === Infinity ? {} : { end: range.end - 1 }) } : {});
      let answer: unknown;
      stream.once('response', (response: unknown) => {answer = response;});
      const stop = (): void => {stream.destroy();};
      signal?.addEventListener('abort', stop, { once: true });
      try {
        const body = await collect(stream);
        return {
          contents: cutRange(body, range, statusOf(answer) !== 200, headerOf(answer, 'content-range')),
          version: headerOf(answer, 'x-goog-generation'),
        };
      } finally {
        signal?.removeEventListener('abort', stop);
      }
    },

    async head(key) {
      const [{ size, updated, generation, metadata }] = await (await fileAt(key)).getMetadata();
      const writeId = metadata?.[WRITE_ID_FIELD];
      return {
        size: Number(size),
        modifiedAt: timeOf(updated),
        version: generation === undefined ? undefined : String(generation),
        writeId: typeof writeId === 'string' ? writeId : undefined,
      };
    },

    async write(key, contents, condition) {
      const file = await fileAt(key);
      const body = Buffer.from(contents.buffer, contents.byteOffset, contents.byteLength);
      const checksum = file.storage.crc32cGenerator();
      checksum.update(body);
      await file.save(body, {
        resumable: false,
        // The service compares the checksum before it stores the object. The client would only do so afterwards.
        validation: false,
        contentType: CONTENT_TYPE,
        metadata: {
          crc32c: checksum.toString(),
          ...(condition && { metadata: { [WRITE_ID_FIELD]: condition.writeId } }),
        },
        ...(condition && { preconditionOpts: { ifGenerationMatch: condition.version ?? 0 } }),
      });
      const { generation } = file.metadata;
      return generation === undefined ? undefined : String(generation);
    },

    async remove(keys) {
      for (const key of keys) {await (await fileAt(key)).delete({ ignoreNotFound: true });}
    },
  };
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null;
}

/** Client versions differ in whether they pass the HTTP response or only its body. */
function prefixesOf(answer: unknown): readonly string[] {
  const page = isRecord(answer) && isRecord(answer.data) ? answer.data : answer;
  const prefixes = isRecord(page) ? page.prefixes : undefined;
  return Array.isArray(prefixes) ? prefixes.filter((prefix) => typeof prefix === 'string') : [];
}

function statusOf(answer: unknown): unknown {
  return isRecord(answer) ? answer.status ?? answer.statusCode : undefined;
}

function headerOf(answer: unknown, name: string): string | undefined {
  const headers = isRecord(answer) ? answer.headers : undefined;
  if (!isRecord(headers)) {return undefined;}
  const value: unknown = typeof headers.get === 'function' ? headers.get(name) : headers[name];
  return typeof value === 'string' ? value : undefined;
}
