import { HudiError, invalid } from './errors.js';
import {
  checkRange, cutRange, expectedBytes, isMissing, isPastEnd, rangeHeader, requestLimits, retry, serviceError, storageFailure, timeOf,
} from './cloud-storage-utils.js';
import type { RequestLimits, RetryOptions } from './cloud-storage-utils.js';
import { checkKey, notFound } from './storage.js';
import type { ByteRange, HudiStorage, StorageEntry, StorageStat } from './storage.js';

/** Returns the direct children of a folder of the table, such as `''`, `.hoodie` or `city=paris`. */
export type HttpStorageLister = (directory: string, signal?: AbortSignal) => Promise<readonly StorageEntry[]>;

export type HttpHeaders = NonNullable<ConstructorParameters<typeof Headers>[0]>;

export interface HttpConnectionOptions extends RetryOptions {
  /** Lists folders, which plain HTTP cannot do. Reading a table needs it. */
  readonly list?: HttpStorageLister;
  /** Headers for every request, or a function that returns fresh ones, for tokens that expire. */
  readonly headers?: HttpHeaders | (() => HttpHeaders | Promise<HttpHeaders>);
  /** Replaces the global `fetch`. */
  readonly fetch?: typeof fetch;
}

export interface HttpStorageOptions extends HttpConnectionOptions {
  /** The URL of the table folder. Its query string, such as a signature, goes along with every request. */
  readonly baseUrl: string | URL;
}

const MAX_REDIRECTS = 10;
const REDIRECTS = new Set([301, 302, 303, 307, 308]);

/**
 * A table behind any web server or CDN, for reading only. It works in browsers, and downloads just the byte ranges it
 * needs when the server supports range requests.
 *
 * HTTP has no request that lists a folder. Pass `list` to answer that from a place that knows the files, such as an
 * endpoint of your own or an index written next to the table:
 *
 * ```ts
 * const index = await (await fetch('https://example.com/trips-index.json')).json();
 * new HttpStorage('https://example.com/trips', { list: async (directory) => index[directory] ?? [] });
 * ```
 *
 * Each entry has a `name`, `directory` and `size`. From another origin, a browser needs CORS headers of the server that
 * allow the `Range` header and expose `Content-Range`.
 */
export class HttpStorage implements HudiStorage {
  /** The URL of the table folder without its query string. */
  readonly location: string;
  readonly #base: URL;
  readonly #list: HttpStorageLister | undefined;
  readonly #headers: HttpConnectionOptions['headers'];
  readonly #fetch: typeof fetch;
  readonly #limits: RequestLimits;

  constructor(baseUrl: string | URL, options?: HttpConnectionOptions);
  constructor(options: HttpStorageOptions);
  constructor(from: string | URL | HttpStorageOptions, connection: HttpConnectionOptions = {}) {
    const located = typeof from === 'string' || from instanceof URL;
    const options = located ? connection : from;
    const url = String(located ? from : from.baseUrl);
    if (!/^https?:\/\//i.test(url) || !URL.canParse(url)) {
      throw invalid('HTTP storage needs an http:// or https:// URL');
    }
    this.#base = new URL(url);
    if (this.#base.username || this.#base.password) {
      throw invalid('Pass credentials as headers instead of in the URL');
    }
    this.#base.pathname = this.#base.pathname.replace(/\/+$/, '');
    this.#base.hash = '';
    this.location = this.#base.origin + this.#base.pathname.replace(/\/$/, '');
    this.#list = options.list;
    this.#headers = options.headers;
    this.#fetch = options.fetch ?? globalThis.fetch;
    this.#limits = requestLimits(options);
  }

  async list(directory: string, signal?: AbortSignal): Promise<readonly StorageEntry[]> {
    const lister = this.#list;
    if (!lister) {
      throw new HudiError('INVALID_OPERATION', 'HTTP cannot list folders. Pass a list callback to HttpStorage');
    }
    const folder = checkKey(directory).replace(/\/+$/, '');
    try {
      return await lister(folder, signal);
    } catch (error) {
      throw storageFailure(error, folder, signal);
    }
  }

  async read(key: string, range?: ByteRange, signal?: AbortSignal): Promise<Uint8Array> {
    if (range && !(range.end > range.start)) {
      if (await this.stat(key, signal)) {return new Uint8Array();}
      throw notFound(key);
    }
    const url = this.#url(key);
    checkRange(range);
    try {
      return await retry(async (own) => {
        const headers = range ? { Range: rangeHeader(range) ?? '' } : {};
        const response = await this.#request(url, 'GET', headers, own);
        const body = new Uint8Array(await networkRequest(response.arrayBuffer()));
        return cutRange(body, range, response.status === 206, response.headers.get('Content-Range'));
      }, this.#limits, signal, expectedBytes(range));
    } catch (error) {
      if (!signal?.aborted) {
        if (range && isPastEnd(error)) {return new Uint8Array();}
        if (isMissing(error)) {throw notFound(key, error);}
      }
      throw storageFailure(error, key, signal);
    }
  }

  async stat(key: string, signal?: AbortSignal): Promise<StorageStat | undefined> {
    if (key === '') {return undefined;}
    const url = this.#url(key);
    try {
      return await retry(async (own) => (
        await this.#statHead(url, own) ?? this.#statRange(url, own)
      ), this.#limits, signal);
    } catch (error) {
      if (!signal?.aborted && isMissing(error)) {return undefined;}
      throw storageFailure(error, key, signal);
    }
  }

  /** Undefined when the server refuses HEAD or does not tell the size of the file itself. */
  async #statHead(url: URL, signal: AbortSignal | undefined): Promise<StorageStat | undefined> {
    try {
      const { headers } = await this.#request(url, 'HEAD', { 'Accept-Encoding': 'identity' }, signal);
      return statOf(plainLength(headers), headers);
    } catch (error) {
      // Signed URLs are often valid for GET alone.
      const status = error instanceof Error && 'statusCode' in error ? error.statusCode : undefined;
      if (status === 403 || status === 405 || status === 501) {return undefined;}
      throw error;
    }
  }

  async #statRange(url: URL, signal: AbortSignal | undefined): Promise<StorageStat> {
    let response: Response;
    try {
      response = await this.#request(url, 'GET', { Range: 'bytes=0-0' }, signal);
    } catch (error) {
      // An empty file has no first byte.
      if (isPastEnd(error)) {return { size: 0 };}
      throw error;
    }
    const { headers, status, body } = response;
    const total = /\/(\d+)$/.exec(headers.get('Content-Range') ?? '')?.[1];
    const known = statOf(status === 206 ? total : plainLength(headers), headers);
    if (known) {
      await body?.cancel().catch(() => undefined);
      return known;
    }
    if (status === 206) {
      throw new Error('The server must send Content-Length or Content-Range, and expose it to browsers');
    }
    return { size: (await networkRequest(response.arrayBuffer())).byteLength };
  }

  #url(key: string): URL {
    if (key === '') {throw notFound(key);}
    const url = new URL(this.#base);
    const path = checkKey(key).split('/').map(encodeURIComponent).join('/');
    url.pathname = `${this.#base.pathname.replace(/\/$/, '')}/${path}`;
    return url;
  }

  async #request(
    url: URL, method: string, own: Readonly<Record<string, string>>, signal: AbortSignal | undefined,
  ): Promise<Response> {
    let headers = new Headers(typeof this.#headers === 'function' ? await this.#headers() : this.#headers);
    const personal = [...headers.keys()].length > 0;
    for (const [name, value] of Object.entries(own)) {headers.set(name, value);}
    const send = this.#fetch;
    let target = url;
    let redirect: 'follow' | 'manual' = personal ? 'manual' : 'follow';
    for (let hops = 0; ; hops++) {
      const response = await networkRequest(send(target, {
        method, headers, redirect, ...(signal ? { signal } : {}),
      }));
      if (response.ok) {return response;}
      const next = response.headers.get('Location');
      if (response.type === 'opaqueredirect') {
        // A browser hides where a redirect goes, and drops the credentials by itself on the way to another origin.
        redirect = 'follow';
      } else {
        await response.body?.cancel().catch(() => undefined);
        if (!REDIRECTS.has(response.status) || next === null || hops === MAX_REDIRECTS) {
          throw serviceError(`The server answered ${response.statusText || 'with an error'}`, response.status);
        }
        const following = new URL(next, target);
        // The configured headers are meant for the server of the table alone.
        if (following.origin !== target.origin) {headers = new Headers(own);}
        target = following;
      }
    }
  }
}

/** The length of a compressed answer says nothing about the file. */
function plainLength(headers: Headers): string | null {
  return (headers.get('Content-Encoding') ?? 'identity') === 'identity' ? headers.get('Content-Length') : null;
}

function statOf(size: string | null | undefined, headers: Headers): StorageStat | undefined {
  if (!size || !/^\d+$/.test(size)) {return undefined;}
  const modifiedAt = timeOf(headers.get('Last-Modified'));
  return modifiedAt === undefined ? { size: Number(size) } : { size: Number(size), modifiedAt };
}

/** `fetch` reports every network failure as a TypeError without a code. */
async function networkRequest<T>(request: Promise<T>): Promise<T> {
  try {
    return await request;
  } catch (error) {
    if (!(error instanceof TypeError)) {throw error;}
    throw Object.assign(new Error(error.message, { cause: error.cause ?? error }), { code: 'REQUEST_SEND_ERROR' });
  }
}
