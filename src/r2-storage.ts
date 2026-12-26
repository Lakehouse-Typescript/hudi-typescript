import type { S3Client, S3ClientConfig } from '@aws-sdk/client-s3';
import { invalid } from './errors.js';
import { CloudStorage, locationOf, normalizePrefix, parseBucketUri } from './cloud-storage-utils.js';
import type { RetryOptions } from './cloud-storage-utils.js';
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
 * A table in Cloudflare R2, reached through the S3 API from anywhere. Inside a Worker, use `R2BindingStorage`.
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
