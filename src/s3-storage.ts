import type * as S3Sdk from '@aws-sdk/client-s3';
import type { S3Client, S3ClientConfig } from '@aws-sdk/client-s3';
import { UnsupportedHudiFeatureError, invalid } from './errors.js';
import {
  CONTENT_TYPE, CloudStorage, WRITE_ID_FIELD, cutRange, isMissing, locationOf, missingSdk, normalizePrefix,
  parseBucketUri, rangeHeader, serviceError, timeOf,
} from './cloud-storage-utils.js';
import type { ListedPage, ObjectDriver, RetryOptions } from './cloud-storage-utils.js';

/** How to reach S3. Whatever is left out comes from the usual places of the AWS SDK, such as `AWS_REGION`. */
export interface S3ConnectionOptions extends RetryOptions {
  /** An existing client. The options below only apply to a client that this storage creates. */
  readonly client?: S3Client;
  readonly region?: string;
  /** The URL of another S3-compatible service, such as MinIO. */
  readonly endpoint?: string | URL;
  /** Puts the bucket into the path instead of the host name, which many S3-compatible services need. */
  readonly forcePathStyle?: boolean;
  readonly credentials?: NonNullable<S3ClientConfig['credentials']>;
  /** Any other setting of the S3 client. */
  readonly config?: S3ClientConfig;
}

export interface S3StorageOptions extends S3ConnectionOptions {
  readonly bucket: string;
  /** The table folder in the bucket. The bucket itself when left out. */
  readonly prefix?: string;
}

/**
 * A table in Amazon S3 or a service that speaks its protocol.
 *
 * ```ts
 * new S3Storage('s3://bucket/trips', { region: 'eu-west-1' });
 * new S3Storage({ client, bucket: 'bucket', prefix: 'trips' });
 * ```
 *
 * Commits rely on conditional writes. AWS always honours them. Any other endpoint is asked once before the first
 * commit, which leaves an empty object in the `.hoodie/.aux` folder, and one that ignores the conditions is rejected.
 */
export class S3Storage extends CloudStorage {
  readonly bucket: string;
  readonly #connection: S3ConnectionOptions;

  /** Takes an `s3://` or `s3a://` location literally: a folder named `city=a%2Fb` is written exactly like that. */
  constructor(location: string, options?: S3ConnectionOptions);
  constructor(options: S3StorageOptions);
  constructor(from: string | S3StorageOptions, connection: S3ConnectionOptions = {}) {
    const options = typeof from === 'string' ? connection : from;
    const { scheme, bucket, prefix } = typeof from === 'string'
      ? parseBucketUri(from, ['s3', 's3a', 's3n'])
      : { scheme: 's3', bucket: from.bucket, prefix: normalizePrefix(from.prefix) };
    if (!bucket) {throw invalid('S3 storage needs a bucket name');}
    super({
      ...options,
      location: locationOf(`${scheme}://${bucket}`, prefix),
      prefix,
      driver: s3Driver({
        bucket,
        connect: s3Connection(options.client, () => ({
          ...options.config,
          ...(options.region === undefined ? {} : { region: options.region }),
          ...(options.endpoint === undefined ? {} : { endpoint: String(options.endpoint) }),
          ...(options.forcePathStyle === undefined ? {} : { forcePathStyle: options.forcePathStyle }),
          ...(options.credentials === undefined ? {} : { credentials: options.credentials }),
        })),
        conditionCheckKey: `${prefix && `${prefix}/`}.hoodie/.aux/.hudi-typescript-conditional-writes`,
      }),
    });
    this.bucket = bucket;
    this.#connection = options;
  }

  at(location: string): S3Storage {
    return new S3Storage(location, this.#connection);
  }
}

interface S3Connection {
  readonly sdk: typeof S3Sdk;
  readonly client: S3Client;
}

/** @internal Loads the SDK with the first request, so that importing this module works without it. */
export function s3Connection(
  existing: S3Client | undefined, config: () => S3ClientConfig,
): () => Promise<S3Connection> {
  let connection: Promise<S3Connection> | undefined;
  return () => {
    connection ??= import('@aws-sdk/client-s3').catch(missingSdk('@aws-sdk/client-s3')).then((sdk) => ({
      sdk, client: existing ?? new sdk.S3Client({ maxAttempts: 1, ...config() }),
    }));
    return connection;
  };
}

interface S3DriverOptions {
  readonly bucket: string;
  readonly connect: () => Promise<S3Connection>;
  /** Where to test conditional writes. Undefined for a service that is known to honour them. */
  readonly conditionCheckKey?: string;
}

/** @internal The S3 protocol, which R2 speaks as well. */
export function s3Driver({ bucket: Bucket, connect, conditionCheckKey }: S3DriverOptions): ObjectDriver {
  const checks = new Map<string, Promise<void>>();

  type Condition = { readonly IfMatch: string } | { readonly IfNoneMatch: '*' };

  const checkConditions = async (condition: Condition): Promise<void> => {
    const { sdk, client } = await connect();
    if (conditionCheckKey === undefined || await isAws(client)) {return;}
    // No object has this ETag, and the second write always finds an object. A service that honours conditions says no.
    const impossible: Condition = 'IfMatch' in condition ? { IfMatch: `"${'0'.repeat(32)}"` } : condition;
    for (let attempt = 0; attempt < 2; attempt++) {
      try {
        await client.send(new sdk.PutObjectCommand({
          Bucket, Key: conditionCheckKey, Body: new Uint8Array(), ...impossible,
        }));
      } catch (error) {
        const status = error instanceof sdk.S3ServiceException ? error.$metadata.httpStatusCode : undefined;
        if (status === 409 || status === 412 || isMissing(error)) {return;}
        throw error;
      }
    }
    throw new UnsupportedHudiFeatureError(
      `The S3 endpoint ignores ${Object.keys(condition).join()}, so concurrent writers could overwrite each other`,
    );
  };

  const ensureConditions = async (condition: Condition): Promise<void> => {
    const [name = ''] = Object.keys(condition);
    const check = checks.get(name) ?? checkConditions(condition);
    checks.set(name, check);
    try {
      await check;
    } catch (error) {
      if (checks.get(name) === check) {checks.delete(name);}
      throw error;
    }
  };

  return {
    removeSize: 1_000,
    removeParallel: 4,

    async list(Prefix, Delimiter, ContinuationToken, signal): Promise<ListedPage> {
      const { sdk, client } = await connect();
      // XML cannot hold every character of a key, so the service is asked to encode them.
      const page = await client.send(new sdk.ListObjectsV2Command({
        Bucket, Prefix, Delimiter, ContinuationToken, EncodingType: 'url',
      }), abortedBy(signal));
      const encoded = page.EncodingType === 'url';
      const decode = (key = ''): string => (encoded ? decodeURIComponent(key.replaceAll('+', ' ')) : key);
      if (page.IsTruncated && !page.NextContinuationToken) {
        throw new Error('S3 cut off a listing without a continuation token');
      }
      return {
        objects: (page.Contents ?? []).map(({ Key, Size, LastModified }) => ({
          key: decode(Key), size: Size ?? 0, modifiedAt: timeOf(LastModified),
        })),
        folders: (page.CommonPrefixes ?? []).map((folder) => decode(folder.Prefix)),
        next: page.IsTruncated ? page.NextContinuationToken : undefined,
      };
    },

    async read(Key, range, signal) {
      const { sdk, client } = await connect();
      const request = new sdk.GetObjectCommand({ Bucket, Key, Range: rangeHeader(range) });
      const answer = await client.send(request, abortedBy(signal));
      const body = await answer.Body?.transformToByteArray() ?? new Uint8Array();
      const contents = new Uint8Array(body.buffer, body.byteOffset, body.length);
      return {
        contents: cutRange(contents, range, answer.$metadata.httpStatusCode === 206, answer.ContentRange),
        version: answer.ETag,
      };
    },

    async head(Key, signal) {
      const { sdk, client } = await connect();
      const answer = await client.send(new sdk.HeadObjectCommand({ Bucket, Key }), abortedBy(signal));
      return {
        size: answer.ContentLength ?? 0,
        modifiedAt: timeOf(answer.LastModified),
        version: answer.ETag,
        writeId: answer.Metadata?.[WRITE_ID_FIELD],
      };
    },

    async write(Key, Body, condition, signal) {
      const { sdk, client } = await connect();
      const conditions: Condition | undefined = condition
        && (condition.version === undefined ? { IfNoneMatch: '*' } : { IfMatch: condition.version });
      if (conditions) {await ensureConditions(conditions);}
      const answer = await client.send(new sdk.PutObjectCommand({
        Bucket, Key, Body, ContentType: CONTENT_TYPE, ...conditions,
        ...(condition ? { Metadata: { [WRITE_ID_FIELD]: condition.writeId } } : {}),
      }), abortedBy(signal));
      return answer.ETag;
    },

    async remove(keys, signal) {
      const { sdk, client } = await connect();
      const [first] = keys;
      if (first !== undefined && keys.length === 1) {
        await client.send(new sdk.DeleteObjectCommand({ Bucket, Key: first }), abortedBy(signal));
        return;
      }
      const answer = await client.send(new sdk.DeleteObjectsCommand({
        Bucket, Delete: { Objects: keys.map((Key) => ({ Key })), Quiet: true },
      }), abortedBy(signal));
      const failure = answer.Errors?.find(({ Code }) => Code !== 'NoSuchKey');
      if (failure) {
        throw serviceError(`${failure.Message ?? 'S3 kept the object'}: ${failure.Key}`, 200, failure.Code);
      }
    },
  };
}

function abortedBy(signal: AbortSignal | undefined): { readonly abortSignal?: AbortSignal } {
  return signal ? { abortSignal: signal } : {};
}

async function isAws(client: S3Client): Promise<boolean> {
  const { endpoint } = client.config;
  if (endpoint) {return /\.amazonaws\.com(\.cn)?$/.test((await endpoint()).hostname);}
  const { AWS_ENDPOINT_URL, AWS_ENDPOINT_URL_S3 } = globalThis.process?.env ?? {};
  return !AWS_ENDPOINT_URL && !AWS_ENDPOINT_URL_S3;
}
