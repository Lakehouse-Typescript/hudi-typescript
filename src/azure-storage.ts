import type {
  AnonymousCredential, BlobItem, BlobPrefix, ContainerClient, StoragePipelineOptions, StorageSharedKeyCredential,
} from '@azure/storage-blob';
import { invalid } from './errors.js';
import {
  CloudStorage, WRITE_ID_FIELD, collect, cutRange, locationOf, missingSdk, normalizePrefix, serviceError, timeOf,
} from './cloud-storage-utils.js';
import type { ListedObject, ListedPage, ObjectDriver, RetryOptions } from './cloud-storage-utils.js';

/** What the credentials of `@azure/identity` offer. */
export interface AzureTokenCredential {
  getToken(scopes: string | string[]): Promise<{ readonly token: string; readonly expiresOnTimestamp: number } | null>;
}

export type AzureCredential = AnonymousCredential | StorageSharedKeyCredential | AzureTokenCredential;

export interface AzureConnectionOptions extends RetryOptions {
  /** An access key or a token credential. Leave it out for a public container or a URL with a SAS token. */
  readonly credential?: AzureCredential;
  /** Any other setting of the Azure client. */
  readonly clientOptions?: StoragePipelineOptions;
}

/** A container given as a client, as a URL or by connection string, and the table folder in it. */
export type AzureStorageOptions = RetryOptions & {
  /** The table folder in the container. The container itself when left out. */
  readonly prefix?: string;
} & (
  | { readonly containerClient: ContainerClient }
  | AzureConnectionOptions & { readonly containerUrl: string | URL }
  | Omit<AzureConnectionOptions, 'credential'> & { readonly connectionString: string; readonly container: string }
);

interface AzureTarget {
  readonly location: string;
  readonly containerUrl: string;
  readonly prefix: string;
}

/**
 * A table in Azure Blob Storage or Data Lake Storage Gen2, both through the Blob endpoint.
 *
 * ```ts
 * new AzureStorage('abfss://container@account.dfs.core.windows.net/trips', { credential });
 * new AzureStorage('https://account.blob.core.windows.net/container/trips?<SAS token>');
 * new AzureStorage({ connectionString, container: 'container', prefix: 'trips' });
 * ```
 */
export class AzureStorage extends CloudStorage {
  readonly #options: AzureConnectionOptions | AzureStorageOptions;
  readonly #containerUrl: string;

  /**
   * Takes an `abfs://`, `abfss://`, `wasb://` or `wasbs://` location literally, and an `https://` location as a URL,
   * with URL decoding.
   */
  constructor(location: string | URL, options?: AzureConnectionOptions);
  constructor(options: AzureStorageOptions);
  constructor(from: string | URL | AzureStorageOptions, connection: AzureConnectionOptions = {}) {
    const located = typeof from === 'string' || from instanceof URL;
    const options = located ? connection : from;
    const target = located ? parseLocation(String(from)) : parseOptions(from);
    const { location, prefix } = target;
    super({ ...options, location, prefix, driver: azureDriver(connector(target, options)) });
    this.#options = options;
    this.#containerUrl = target.containerUrl;
  }

  /** Stays with the account, so that its credentials only go there. */
  at(location: string): AzureStorage {
    const { containerUrl, prefix } = parseLocation(location);
    const options = this.#options;
    const own = new URL(this.#containerUrl);
    const other = new URL(containerUrl);
    const parent = ({ origin, pathname }: URL): string => origin + pathname.slice(0, pathname.lastIndexOf('/'));
    if (parent(own) !== parent(other)) {throw invalid(`${location} is not in the storage account of the table`);}
    if (own.pathname === other.pathname) {return new AzureStorage('containerClient' in options || 'connectionString' in options ? { ...options, prefix } : { ...options, containerUrl: own, prefix });}
    if ('containerClient' in options) {throw invalid(`${location} is not in the container of the table`);}
    const container = other.pathname.slice(other.pathname.lastIndexOf('/') + 1);
    if ('connectionString' in options) {return new AzureStorage({ ...options, container, prefix });}
    other.search = own.search;
    return new AzureStorage({ ...options, containerUrl: other, prefix });
  }
}

function parseOptions(options: AzureStorageOptions): AzureTarget {
  const target = parseLocation(containerUrlOf(options));
  if (target.prefix !== '') {throw invalid('Put the table folder into prefix instead of the container URL');}
  const prefix = normalizePrefix(options.prefix);
  const encoded = target.location.startsWith('http') ? prefix.split('/').map(encodeURIComponent).join('/') : prefix;
  return { ...target, prefix, location: locationOf(target.location, encoded) };
}

function containerUrlOf(options: AzureStorageOptions): string {
  if ('containerClient' in options) {return options.containerClient.url;}
  if ('containerUrl' in options) {return String(options.containerUrl);}
  if (!options.container) {throw invalid('Azure storage needs a container name');}
  const settings = new Map(options.connectionString.split(';').map((setting) => {
    const [name = '', ...value] = setting.split('=');
    return [name.trim().toLowerCase(), value.join('=').trim()];
  }));
  const endpoint = settings.get('usedevelopmentstorage') === 'true' ? 'http://127.0.0.1:10000/devstoreaccount1'
    : settings.get('blobendpoint') || `https://${settings.get('accountname') ?? ''}.blob.${
      settings.get('endpointsuffix') || 'core.windows.net'}`;
  return `${endpoint.replace(/\/+$/, '')}/${options.container}`;
}

function parseLocation(location: string): AzureTarget {
  const [, scheme, container, host, folder] = /^(abfss?|wasbs?):\/\/([^@/]+)@([^/]+)(.*)$/is.exec(location) ?? [];
  if (scheme !== undefined && container !== undefined && host !== undefined) {
    const prefix = normalizePrefix(folder);
    return {
      location: locationOf(`${scheme.toLowerCase()}://${container}@${host}`, prefix),
      containerUrl: `https://${host.replace(/\.dfs\./i, '.blob.')}/${container}`,
      prefix,
    };
  }
  if (!/^https?:\/\//i.test(location) || !URL.canParse(location)) {
    const shown = JSON.stringify(location.replace(/\?.*$/s, ''));
    throw invalid('Expected a location such as abfss://container@account.dfs.core.windows.net/folder or '
      + `https://account.blob.core.windows.net/container/folder instead of ${shown}`);
  }
  return parseUrl(new URL(location));
}

function parseUrl(url: URL): AzureTarget {
  const parts = url.pathname.split('/').filter((part) => part !== '');
  // An emulator has no host name per account, so the account is the first part of the path.
  const account = !url.hostname.includes('.') || /^\d+(\.\d+){3}$/.test(url.hostname) ? parts.splice(0, 1) : [];
  const [container, ...folder] = parts;
  if (container === undefined) {throw invalid('The Azure location names no container');}
  const prefix = normalizePrefix(folder.map(decodePart).join('/'));
  const path = [...account, container].join('/');
  const [, name, domain] = /^([^.]+)\.(?:blob|dfs)\.(.+)$/i.exec(url.host) ?? [];
  return {
    location: name === undefined || domain === undefined
      ? locationOf(`${url.origin}/${path}`, folder.join('/'))
      : locationOf(`abfss://${container}@${name}.dfs.${domain}`, prefix),
    containerUrl: `${url.protocol}//${url.host.replace(/\.dfs\./i, '.blob.')}/${path}${url.search}`,
    prefix,
  };
}

function decodePart(part: string): string {
  try {
    return decodeURIComponent(part);
  } catch (error) {
    throw invalid(`The Azure location has a malformed URL part: ${part}`, error);
  }
}

function connector(
  target: AzureTarget, options: AzureConnectionOptions | AzureStorageOptions,
): () => Promise<ContainerClient> {
  if ('containerClient' in options) {return () => Promise.resolve(options.containerClient);}
  let connection: Promise<ContainerClient> | undefined;
  return () => {
    connection ??= import('@azure/storage-blob').catch(missingSdk('@azure/storage-blob')).then((sdk) => {
      const { clientOptions } = options;
      const settings = { ...clientOptions, retryOptions: { maxTries: 1, ...clientOptions?.retryOptions } };
      return 'connectionString' in options
        ? new sdk.ContainerClient(options.connectionString, options.container, settings)
        : new sdk.ContainerClient(target.containerUrl, options.credential, settings);
    });
    return connection;
  };
}

function azureDriver(connect: () => Promise<ContainerClient>): ObjectDriver {
  return {
    removeSize: 1,
    removeParallel: 32,
    keepsFolders: true,

    async list(prefix, delimiter, continuationToken, signal): Promise<ListedPage> {
      const container = await connect();
      const options = { prefix, includeMetadata: true, ...abortedBy(signal) };
      const from = continuationToken === undefined ? {} : { continuationToken };
      const { value: page } = delimiter === undefined
        ? await container.listBlobsFlat(options).byPage(from).next()
        : await container.listBlobsByHierarchy(delimiter, options).byPage(from).next();
      if (!page) {return { objects: [], folders: [], next: undefined };}
      const { segment, continuationToken: next } = page;
      return {
        objects: segment.blobItems.map(listed),
        folders: 'blobPrefixes' in segment ? (segment.blobPrefixes ?? []).map(({ name }: BlobPrefix) => name) : [],
        next: next || undefined,
      };
    },

    async read(key, range, signal) {
      const blob = (await connect()).getBlobClient(key);
      const length = range && range.end !== Infinity ? range.end - range.start : undefined;
      const answer = await blob.download(range?.start, length, abortedBy(signal));
      if (isFolder(answer.metadata)) {throw serviceError('The path is a folder', 404);}
      const body = answer.readableStreamBody
        ? await collect(answer.readableStreamBody)
        : new Uint8Array(await (await answer.blobBody)?.arrayBuffer() ?? []);
      const contents = cutRange(body, range, answer.contentRange !== undefined, answer.contentRange);
      return { contents, version: answer.etag };
    },

    async head(key, signal) {
      const properties = await (await connect()).getBlobClient(key).getProperties(abortedBy(signal));
      return {
        size: properties.contentLength ?? 0,
        modifiedAt: timeOf(properties.lastModified),
        version: properties.etag,
        writeId: properties.metadata?.[WRITE_ID_FIELD],
        folder: isFolder(properties.metadata),
      };
    },

    async write(key, contents, condition, signal) {
      const answer = await (await connect()).getBlockBlobClient(key).uploadData(contents, {
        ...abortedBy(signal),
        ...(condition && {
          conditions: condition.version === undefined ? { ifNoneMatch: '*' } : { ifMatch: condition.version },
          metadata: { [WRITE_ID_FIELD]: condition.writeId },
        }),
      });
      return answer.etag;
    },

    async remove(keys, signal) {
      const container = await connect();
      for (const key of keys) {await container.getBlobClient(key).delete(abortedBy(signal));}
    },
  };
}

function abortedBy(signal: AbortSignal | undefined): { readonly abortSignal?: AbortSignal } {
  return signal ? { abortSignal: signal } : {};
}

/** Data Lake Storage and the Hadoop connector keep a folder as an empty blob with this metadata. */
function isFolder(metadata: Record<string, string> | undefined): boolean {
  return Object.entries(metadata ?? {})
    .some(([name, value]) => name.toLowerCase() === 'hdi_isfolder' && value.toLowerCase() === 'true');
}

function listed({ name, properties, metadata }: BlobItem): ListedObject {
  const { contentLength, lastModified } = properties;
  return { key: name, size: contentLength ?? 0, modifiedAt: timeOf(lastModified), folder: isFolder(metadata) };
}
