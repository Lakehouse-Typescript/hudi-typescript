import type { S3Client, S3ClientConfig } from '@aws-sdk/client-s3';
import { invalid } from './errors.js';
import {
  CONTENT_TYPE, CloudStorage, WRITE_ID_FIELD, isTransient, locationOf, normalizePrefix, parseBucketUri, serviceError,
  timeOf,
} from './cloud-storage-utils.js';
import type { ListedPage, ObjectDriver, ObjectHead, RetryOptions } from './cloud-storage-utils.js';
import { s3Connection, s3Driver } from './s3-storage.js';

/** How to reach R2 through its S3 API: an existing `client`, or an account with an R2 API token. */
export interface R2ConnectionOptions extends RetryOptions {
  readonly client?: S3Client;
  readonly accountId?: string;
  readonly accessKeyId?: string;
  readonly secretAccessKey?: string;
  readonly sessionToken?: string;
  /** The URL of a bucket's jurisdiction, such as `https://<account>.eu.r2.cloudflarestorage.com`. */
  readonly endpoint?: string | URL;
}

export interface R2StorageOptions extends R2ConnectionOptions {
  readonly bucket: string;
  /** The table folder in the bucket. The bucket itself when left out. */
  readonly prefix?: string;
}

/**
 * A table in Cloudflare R2, reached through the S3 API from anywhere. Inside a Worker, use {@link R2BindingStorage}.
 *
 * ```ts
 * new R2Storage('s3://bucket/trips', { accountId, accessKeyId, secretAccessKey });
 * ```
 */
export class R2Storage extends CloudStorage {
  readonly bucket: string;
  readonly #connection: R2ConnectionOptions;

  /** Takes an `s3://`, `s3a://` or `r2://` location literally, without URL decoding. */
  constructor(location: string, options: R2ConnectionOptions);
  constructor(options: R2StorageOptions);
  constructor(from: string | R2StorageOptions, connection: R2ConnectionOptions = {}) {
    const options = typeof from === 'string' ? connection : from;
    const { scheme, bucket, prefix } = typeof from === 'string'
      ? parseBucketUri(from, ['s3', 's3a', 'r2'])
      : { scheme: 's3', bucket: from.bucket, prefix: normalizePrefix(from.prefix) };
    if (!bucket) {throw invalid('R2 storage needs a bucket name');}
    const { client } = options;
    super({
      ...options,
      location: locationOf(`${scheme}://${bucket}`, prefix),
      prefix,
      driver: s3Driver({ bucket, connect: s3Connection(client, client ? () => ({}) : r2Config(options)) }),
    });
    this.bucket = bucket;
    this.#connection = options;
  }

  at(location: string): R2Storage {
    return new R2Storage(location, this.#connection);
  }
}

function r2Config(options: R2ConnectionOptions): () => S3ClientConfig {
  const { accountId, accessKeyId, secretAccessKey, sessionToken, endpoint } = options;
  if (endpoint === undefined && !accountId) {
    throw invalid('R2 storage needs an account ID, an endpoint or an S3 client');
  }
  if (!accessKeyId !== !secretAccessKey) {
    throw invalid('R2 needs an access key ID together with its secret access key');
  }
  const session = sessionToken === undefined ? {} : { sessionToken };
  return () => ({
    region: 'auto',
    endpoint: String(endpoint ?? `https://${accountId}.r2.cloudflarestorage.com`),
    forcePathStyle: true,
    requestChecksumCalculation: 'WHEN_REQUIRED',
    responseChecksumValidation: 'WHEN_REQUIRED',
    ...(accessKeyId && secretAccessKey ? { credentials: { accessKeyId, secretAccessKey, ...session } } : {}),
  });
}

export interface R2BindingObject {
  readonly key: string;
  readonly size: number;
  readonly etag: string;
  readonly uploaded: Date;
  readonly customMetadata?: Record<string, string>;
}

export interface R2BindingObjectBody extends R2BindingObject {
  arrayBuffer(): Promise<ArrayBuffer>;
}

/** The part of the `R2Bucket` type of a Worker that {@link R2BindingStorage} uses. */
export interface R2BucketBinding {
  head(key: string): Promise<R2BindingObject | null>;
  get(key: string, options?: { range?: { offset: number; length?: number } }): Promise<R2BindingObjectBody | null>;
  put(key: string, value: Uint8Array, options?: {
    /** `{ etagMatches }`, or `Headers` with `If-None-Match`. */
    onlyIf?: object;
    httpMetadata?: { contentType: string };
    customMetadata?: Record<string, string>;
  }): Promise<R2BindingObject | null>;
  delete(keys: string[]): Promise<void>;
  list(options?: { prefix?: string; delimiter?: string; cursor?: string }): Promise<{
    objects: R2BindingObject[];
    delimitedPrefixes: string[];
    truncated: boolean;
    cursor?: string;
  }>;
}

export interface R2BindingStorageOptions extends RetryOptions {
  /** The bucket binding from the environment of the Worker, such as `env.TABLES`. */
  readonly binding: R2BucketBinding;
  /** The table folder in the bucket. The bucket itself when left out. */
  readonly prefix?: string;
  /** The name of the bucket for {@link R2BindingStorage.location}, since a binding does not know it. */
  readonly bucket?: string;
}

/**
 * A table in Cloudflare R2, reached through the bucket binding of a Worker. It needs neither an SDK nor credentials.
 *
 * ```ts
 * new R2BindingStorage({ binding: env.TABLES, prefix: 'trips' });
 * ```
 */
export class R2BindingStorage extends CloudStorage {
  constructor({ binding, prefix, bucket = 'bucket', ...options }: R2BindingStorageOptions) {
    if (!binding) {throw invalid('R2 binding storage needs a bucket binding');}
    const folder = normalizePrefix(prefix);
    const location = locationOf(`s3://${bucket}`, folder);
    super({ ...options, location, prefix: folder, driver: bindingDriver(binding) });
  }
}

/** The HTTP status of the R2 errors that need an answer. A binding only gives the number at the end of the message. */
const R2_ERROR_STATUS: Readonly<Record<string, number>> = {
  10001: 500, 10039: 416, 10043: 503, 10054: 408, 10058: 429,
};

async function bindingRequest<T>(request: Promise<T>): Promise<T> {
  try {
    return await request;
  } catch (error) {
    if (!(error instanceof Error)) {throw error;}
    const lost = 'retryable' in error && error.retryable === true ? 503 : undefined;
    const status = R2_ERROR_STATUS[/\((\d+)\)$/.exec(error.message)?.[1] ?? ''] ?? lost;
    throw status === undefined ? error : serviceError(error.message, status, undefined, error);
  }
}

function bindingDriver(binding: R2BucketBinding): ObjectDriver {
  const existing = <T>(object: T | null): T => {
    if (object === null) {throw serviceError('The object does not exist', 404, 'NoSuchKey');}
    return object;
  };
  return {
    removeSize: 1_000,
    removeParallel: 4,

    async list(prefix, delimiter, cursor): Promise<ListedPage> {
      const page = await bindingRequest(binding.list({
        prefix, ...(delimiter === undefined ? {} : { delimiter }), ...(cursor === undefined ? {} : { cursor }),
      }));
      if (page.truncated && !page.cursor) {throw new Error('R2 cut off a listing without a cursor');}
      return {
        objects: page.objects.map(({ key, size, uploaded }) => ({ key, size, modifiedAt: timeOf(uploaded) })),
        folders: page.delimitedPrefixes,
        next: page.truncated ? page.cursor : undefined,
      };
    },

    async read(key, range) {
      const options = range && {
        range: { offset: range.start, ...(range.end === Infinity ? {} : { length: range.end - range.start }) },
      };
      const answer = await bindingRequest(binding.get(key, options)).catch(async (error: unknown) => {
        // The local runtime has no clear error for a range that starts at the end, so the size decides.
        const size = range && !isTransient(error) ? (await bindingRequest(binding.head(key)))?.size : undefined;
        if (range && size !== undefined && range.start >= size) {
          throw serviceError('The range starts after the end', 416, 'InvalidRange', error);
        }
        throw error;
      });
      const object = existing(answer);
      const contents = new Uint8Array(await bindingRequest(object.arrayBuffer()));
      const expected = Math.min(range?.end ?? Infinity, object.size) - (range?.start ?? 0);
      if (contents.length !== Math.max(0, expected)) {throw serviceError('R2 returned an incomplete object', 503);}
      return { contents, version: object.etag };
    },

    async head(key): Promise<ObjectHead> {
      const { size, uploaded, etag, customMetadata } = existing(await bindingRequest(binding.head(key)));
      return { size, modifiedAt: timeOf(uploaded), version: etag, writeId: customMetadata?.[WRITE_ID_FIELD] };
    },

    async write(key, contents, condition) {
      const version = condition?.version;
      const stored = await bindingRequest(binding.put(key, contents, {
        httpMetadata: { contentType: CONTENT_TYPE },
        ...(condition && {
          // The binding rejects quotes, which the S3 API puts around the same ETag.
          onlyIf: version === undefined
            ? new Headers({ 'If-None-Match': '*' }) : { etagMatches: version.replaceAll('"', '') },
          customMetadata: { [WRITE_ID_FIELD]: condition.writeId },
        }),
      }));
      if (!stored) {throw serviceError('The condition of the write does not hold', 412, 'PreconditionFailed');}
      return stored.etag;
    },

    async remove(keys) {
      await bindingRequest(binding.delete([...keys]));
    },
  };
}
