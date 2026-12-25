import { HudiError, invalid } from './errors.js';
import { checkKey, notFound } from './storage.js';
import type { ByteRange, HudiStorage, StorageEntry, StorageStat, VersionedContents } from './storage.js';

/** How often a storage repeats a request after a temporary failure. */
export interface RetryOptions {
  /**
   * How many times one request is sent when the service is busy, answers with a server error or drops the connection.
   * The pause between two attempts grows from 0.1 to 5 seconds. Defaults to 6.
   */
  readonly maxAttempts?: number;
  /**
   * Milliseconds after which a request without an answer counts as lost and is sent again. Defaults to a minute, and a second more for
   * each 100 kB that it carries.
   */
  readonly requestTimeout?: number;
}

/** @internal Limits for each request, from the options. */
export interface RequestLimits {
  readonly attempts: number;
  readonly timeout: number | undefined;
}

/** @internal An object in a listing. */
export interface ListedObject {
  readonly key: string;
  readonly size: number;
  readonly modifiedAt: number | undefined;
  /** True for an object that only stands for a folder. */
  readonly folder?: boolean;
}

/** @internal */
export interface ListedPage {
  readonly objects: readonly ListedObject[];
  /** Full prefixes of the folders one level down. */
  readonly folders: readonly string[];
  /** The token of the next page. Undefined on the last page. */
  readonly next: string | undefined;
}

/** @internal */
export interface ObjectHead {
  readonly size: number;
  readonly modifiedAt: number | undefined;
  /** The ETag or generation. */
  readonly version: string | undefined;
  /** The mark of the conditional write that stored the object. */
  readonly writeId: string | undefined;
  readonly folder?: boolean;
}

/** @internal */
export interface ObjectContents {
  readonly contents: Uint8Array;
  readonly version: string | undefined;
}

/** @internal Asks for a write that only succeeds on `version`, or on a free key when `version` is undefined. */
export interface WriteCondition {
  readonly version: string | undefined;
  /** Goes into the metadata of the object, so that a repeated write recognizes its own first attempt. */
  readonly writeId: string;
}

/** @internal The requests of one object store. Each sends one request and rejects with the error of the service. */
export interface ObjectDriver {
  /** How many keys `remove` accepts, and how many of these calls may run at once. */
  readonly removeSize: number;
  readonly removeParallel: number;
  /** True for a store that can keep folders as objects of their own, which have to be removed as well. */
  readonly keepsFolders?: boolean;
  list(
    prefix: string, delimiter: '/' | undefined, token: string | undefined, signal?: AbortSignal,
  ): Promise<ListedPage>;
  read(key: string, range: ByteRange | undefined, signal?: AbortSignal): Promise<ObjectContents>;
  head(key: string, signal?: AbortSignal): Promise<ObjectHead>;
  /** Resolves to the version of the stored object. */
  write(
    key: string, contents: Uint8Array, condition: WriteCondition | undefined, signal?: AbortSignal,
  ): Promise<string | undefined>;
  remove(keys: readonly string[], signal?: AbortSignal): Promise<void>;
}

/** @internal */
export interface CloudStorageSetup extends RetryOptions {
  readonly location: string;
  readonly prefix: string;
  readonly driver: ObjectDriver;
}

/** @internal The metadata field with the mark of a conditional write. Azure only takes letters and digits here. */
export const WRITE_ID_FIELD = 'hudiwriteid';

/** @internal */
export const CONTENT_TYPE = 'application/octet-stream';

const DEFAULT_ATTEMPTS = 6;
const FIRST_DELAY = 100;
const LONGEST_DELAY = 5_000;
const LARGEST_BODY = 1_000_000_000;

/** The part that all object stores share: keys, folders, retries and conditional writes. */
export abstract class CloudStorage implements HudiStorage {
  /** The table folder as a URI. */
  readonly location: string;
  readonly #base: string;
  readonly #driver: ObjectDriver;
  readonly #limits: RequestLimits;

  /** @internal */
  protected constructor({ location, prefix, driver, ...options }: CloudStorageSetup) {
    this.location = location;
    this.#base = prefix && `${prefix}/`;
    this.#driver = driver;
    this.#limits = requestLimits(options);
  }

  async list(directory: string, signal?: AbortSignal): Promise<readonly StorageEntry[]> {
    const prefix = this.#folder(directory);
    const folders = new Set<string>();
    const files: StorageEntry[] = [];
    for await (const page of this.#pages(directory, prefix, '/', signal)) {
      for (const folder of page.folders) {folders.add(folder.slice(prefix.length).replace(/\/$/, ''));}
      for (const object of page.objects) {
        const name = object.key.slice(prefix.length);
        if (object.folder) {folders.add(name);} else if (isFileName(name, object.size)) {
          files.push({ name, directory: false, ...sizeAndTime(object) });
        }
      }
    }
    folders.delete('');
    return [...Array.from(folders, (name) => ({ name, directory: true, size: 0 })), ...files];
  }

  async read(key: string, range?: ByteRange, signal?: AbortSignal): Promise<Uint8Array> {
    if (range && !(range.end > range.start)) {
      if (await this.stat(key, signal)) {return new Uint8Array();}
      throw notFound(key);
    }
    return (await this.#read(key, range, signal)).contents;
  }

  async stat(key: string, signal?: AbortSignal): Promise<StorageStat | undefined> {
    if (key === '') {return undefined;}
    const head = await this.#head(key, this.#key(key), signal);
    return head && !head.folder ? sizeAndTime(head) : undefined;
  }

  async create(key: string, contents: Uint8Array, signal?: AbortSignal): Promise<boolean> {
    return await this.#writeIf(key, contents, undefined, signal) !== undefined;
  }

  async replace(key: string, contents: Uint8Array, signal?: AbortSignal): Promise<void> {
    const name = this.#key(key);
    await this.#send(key, (own) => this.#driver.write(name, contents, undefined, own), signal, contents.length);
  }

  async remove(key: string, signal?: AbortSignal): Promise<void> {
    await this.#remove(key, [this.#key(key)], signal);
  }

  async removeMany(keys: readonly string[], signal?: AbortSignal): Promise<void> {
    await this.#remove(keys[0] ?? '', keys.map((key) => this.#key(key)), signal);
  }

  async removeDirectory(directory: string, signal?: AbortSignal): Promise<void> {
    const prefix = this.#folder(directory);
    if (prefix === this.#base) {throw invalid('The base path of a table cannot be removed');}
    const folders: string[] = [];
    for await (const { objects } of this.#pages(directory, prefix, undefined, signal)) {
      await this.#remove(directory, objects.filter(({ folder }) => !folder).map(({ key }) => key), signal);
      for (const { key, folder } of objects) {if (folder) {folders.push(key);}}
    }
    if (!this.#driver.keepsFolders) {return;}
    const self = prefix.slice(0, -1);
    if ((await this.#head(directory, self, signal))?.folder) {folders.push(self);}
    // The store only removes an empty folder, so the deepest one goes first.
    for (const folder of folders.sort((a, b) => b.length - a.length)) {await this.#remove(directory, [folder], signal);}
  }

  async readVersioned(key: string, signal?: AbortSignal): Promise<VersionedContents | undefined> {
    try {
      const { contents, version } = await this.#read(key, undefined, signal);
      return { contents, version: knownVersion(version, key) };
    } catch (error) {
      if (error instanceof HudiError && error.code === 'FILE_NOT_FOUND') {return undefined;}
      throw error;
    }
  }

  async replaceVersion(
    key: string, contents: Uint8Array, version: string | undefined, signal?: AbortSignal,
  ): Promise<string | undefined> {
    const written = await this.#writeIf(key, contents, version, signal);
    return written && knownVersion(written.version, key);
  }

  #key(key: string): string {
    if (key === '') {throw invalid('A storage key must not be empty');}
    return this.#base + checkKey(key);
  }

  #folder(directory: string): string {
    const folder = checkKey(directory).replace(/\/+$/, '');
    return folder === '' ? this.#base : `${this.#base}${folder}/`;
  }

  async #send<T>(key: string, request: (signal: AbortSignal) => Promise<T>, signal: AbortSignal | undefined, bytes = 0): Promise<T> {
    try {
      return await retry(request, this.#limits, signal, bytes);
    } catch (error) {
      throw storageFailure(error, key, signal);
    }
  }

  async *#pages(
    directory: string, prefix: string, delimiter: '/' | undefined, signal: AbortSignal | undefined,
  ): AsyncGenerator<ListedPage, void, undefined> {
    let token: string | undefined;
    do {
      const previous = token;
      const page = await this.#send(directory, (own) => this.#driver.list(prefix, delimiter, previous, own), signal);
      yield {
        ...page,
        objects: page.objects.filter(({ key }) => key.startsWith(prefix)),
        folders: page.folders.filter((folder) => folder.startsWith(prefix)),
      };
      token = page.next;
      if (token !== undefined && token === previous) {
        throw new HudiError('IO_FAILURE', `The listing of ${directory || 'the table folder'} returned one page twice`);
      }
    } while (token !== undefined);
  }

  async #read(key: string, range: ByteRange | undefined, signal: AbortSignal | undefined): Promise<ObjectContents> {
    if (key === '') {throw notFound(key);}
    const name = this.#key(key);
    checkRange(range);
    try {
      return await retry((own) => this.#driver.read(name, range, own), this.#limits, signal, expectedBytes(range));
    } catch (error) {
      if (!signal?.aborted) {
        if (range && isPastEnd(error)) {return { contents: new Uint8Array(), version: undefined };}
        if (isMissing(error)) {throw notFound(key, error);}
      }
      throw storageFailure(error, key, signal);
    }
  }

  async #head(key: string, name: string, signal: AbortSignal | undefined): Promise<ObjectHead | undefined> {
    try {
      return await retry((own) => this.#driver.head(name, own), this.#limits, signal);
    } catch (error) {
      if (!signal?.aborted && isMissing(error)) {return undefined;}
      throw storageFailure(error, key, signal);
    }
  }

  async #remove(key: string, names: readonly string[], signal: AbortSignal | undefined): Promise<void> {
    const { removeSize, removeParallel } = this.#driver;
    const removeBatch = async (batch: readonly string[]): Promise<void> => {
      try {
        await retry((own) => this.#driver.remove(batch, own), this.#limits, signal);
      } catch (error) {
        if (signal?.aborted || !isMissing(error)) {throw storageFailure(error, key, signal);}
      }
    };
    for (let start = 0; start < names.length;) {
      const batches: Promise<void>[] = [];
      for (; batches.length < removeParallel && start < names.length; start += removeSize) {
        batches.push(removeBatch(names.slice(start, start + removeSize)));
      }
      await Promise.all(batches);
    }
  }

  /** Undefined when another object is in the way. */
  async #writeIf(
    key: string, contents: Uint8Array, version: string | undefined, signal: AbortSignal | undefined,
  ): Promise<{ readonly version: string | undefined } | undefined> {
    const name = this.#key(key);
    const writeId = globalThis.crypto.randomUUID();
    const condition: WriteCondition = { version, writeId };
    try {
      const request = (own: AbortSignal): Promise<string | undefined> => this.#driver.write(name, contents, condition, own);
      return { version: await retry(request, this.#limits, signal, contents.length) };
    } catch (error) {
      const refused = isRefused(error) || (version !== undefined && isMissing(error));
      if (signal?.aborted || !(refused || isTransient(error))) {throw storageFailure(error, key, signal);}
      // An earlier attempt may have stored the object although its answer was lost. The mark tells whose object it is.
      const stored = await this.#head(key, name, signal);
      if (stored?.writeId === writeId) {return { version: stored.version };}
      if (refused || stored?.version !== version) {return undefined;}
      throw storageFailure(error, key, signal);
    }
  }
}

/** @internal About how many bytes a read brings, for its time limit. A read up to the end of a file may bring a big one. */
export function expectedBytes(range: ByteRange | undefined): number {
  return Math.min(range ? range.end - range.start : Infinity, LARGEST_BODY);
}

/** Some clients and networks never tell that a connection is gone. */
async function inTime<T>(request: (signal: AbortSignal) => Promise<T>, milliseconds: number, signal: AbortSignal | undefined): Promise<T> {
  const own = new AbortController();
  const stop = (): void => {own.abort(signal?.reason);};
  signal?.addEventListener('abort', stop, { once: true });
  const timer = setTimeout(() => {own.abort(serviceError(`No answer within ${milliseconds} ms`, 408));}, milliseconds);
  try {return await abortable(request(own.signal), own.signal);} finally {
    clearTimeout(timer);
    signal?.removeEventListener('abort', stop);
  }
}

/** @internal Sends a request until it succeeds, fails for good or has used up its attempts. `bytes` is about what it carries. */
export async function retry<T>(
  request: (signal: AbortSignal) => Promise<T>, { attempts, timeout }: RequestLimits, signal?: AbortSignal, bytes = 0,
): Promise<T> {
  let sent = 0;
  for (let delay = FIRST_DELAY; ; delay = Math.min(delay * 2, LONGEST_DELAY)) {
    signal?.throwIfAborted();
    try {
      return await inTime(request, timeout ?? 60_000 + bytes / 100, signal);
    } catch (error) {
      sent += attemptsOf(error);
      if (signal?.aborted || sent >= attempts || !isTransient(error)) {throw error;}
    }
    await sleep(delay * (0.5 + Math.random() / 2), signal);
  }
}

/** @internal */
export function requestLimits({ maxAttempts = DEFAULT_ATTEMPTS, requestTimeout }: RetryOptions): RequestLimits {
  if (!Number.isSafeInteger(maxAttempts) || maxAttempts < 1) {throw invalid('maxAttempts must be a positive integer');}
  if (requestTimeout !== undefined && !(requestTimeout > 0 && requestTimeout < 2 ** 31)) {throw invalid('requestTimeout must be a number of milliseconds');}
  return { attempts: maxAttempts, timeout: requestTimeout };
}

function abortable<T>(work: Promise<T>, signal: AbortSignal | undefined): Promise<T> {
  if (!signal) {return work;}
  return new Promise((resolve, reject) => {
    const abort = (): void => {reject(signal.reason);};
    signal.addEventListener('abort', abort, { once: true });
    void work.then(resolve, reject).finally(() => {signal.removeEventListener('abort', abort);});
  });
}

async function sleep(milliseconds: number, signal: AbortSignal | undefined): Promise<void> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    await abortable(new Promise<void>((wake) => {timer = setTimeout(wake, milliseconds);}), signal);
  } finally {
    clearTimeout(timer);
  }
}

/** The S3 client repeats requests on its own unless told otherwise, and reports how often it did. */
function attemptsOf(error: unknown): number {
  const attempts = isRecord(error) && isRecord(error.$metadata) ? error.$metadata.attempts : undefined;
  return typeof attempts === 'number' ? Math.max(1, attempts) : 1;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null;
}

const TRANSIENT_STATUS = new Set([408, 429, 500, 502, 503, 504]);
const TRANSIENT_CODES = new Set([
  'ConditionalRequestConflict', 'InternalError', 'InvalidBlockList', 'OperationAborted', 'OperationTimedOut',
  'RequestLimitExceeded', 'RequestTimeout', 'ServerBusy', 'ServiceUnavailable', 'SlowDown', 'Throttling',
  'ThrottlingException', 'TimeoutError', 'TooManyRequests',
  // The Azure client calls a dropped connection an abort. An abort by the caller is handled before.
  'AbortError',
  'CONTENT_DOWNLOAD_MISMATCH', 'PARSE_ERROR', 'REQUEST_SEND_ERROR',
  'EAI_AGAIN', 'ECONNREFUSED', 'ECONNRESET', 'EHOSTUNREACH', 'ENETUNREACH', 'ENOTFOUND', 'EPIPE',
  'ERR_STREAM_PREMATURE_CLOSE', 'ETIMEDOUT',
  'UND_ERR_BODY_TIMEOUT', 'UND_ERR_CONNECT_TIMEOUT', 'UND_ERR_HEADERS_TIMEOUT', 'UND_ERR_SOCKET',
]);
const REFUSED_CODES = ['BlobAlreadyExists', 'PreconditionFailed'];
const MISSING_BUCKET_CODES = ['ContainerNotFound', 'NoSuchBucket'];

/** Every SDK keeps the HTTP status of a failed request somewhere else. */
function statusOf(error: unknown): number | undefined {
  if (!isRecord(error)) {return undefined;}
  const metadata = isRecord(error.$metadata) ? error.$metadata : undefined;
  return [metadata?.httpStatusCode, error.statusCode, error.status, error.code]
    .map((value) => (typeof value === 'string' && /^\d{3}$/.test(value) ? Number(value) : value))
    .find((value) => typeof value === 'number');
}

function hasCode(error: unknown, codes: Iterable<string>): boolean {
  if (!isRecord(error)) {return false;}
  const known = new Set<unknown>(codes);
  return known.has(error.code) || known.has(error.name) || known.has(headerCodeOf(error));
}

/** An answer to HEAD has no body, so Azure names the error in a header. */
function headerCodeOf(error: Record<string, unknown>): unknown {
  return isRecord(error.details) ? error.details.errorCode : undefined;
}

/** @internal True when the same request may succeed a moment later. */
export function isTransient(error: unknown): boolean {
  if (!isRecord(error) || error instanceof HudiError) {return false;}
  const status = statusOf(error);
  if (status !== undefined && TRANSIENT_STATUS.has(status)) {return true;}
  if (hasCode(error, TRANSIENT_CODES)) {return true;}
  // The S3 client has just adjusted its clock to the one of the service.
  if (isRecord(error.$metadata) && error.$metadata.clockSkewCorrected === true) {return true;}
  return (status ?? 0) < 400 && error.cause !== error && isTransient(error.cause);
}

function isRefused(error: unknown): boolean {
  return statusOf(error) === 412 || hasCode(error, REFUSED_CODES);
}

/** @internal */
export function isMissing(error: unknown): boolean {
  return statusOf(error) === 404 && !hasCode(error, MISSING_BUCKET_CODES);
}

/** @internal True for a range that starts at or after the end of the file. */
export function isPastEnd(error: unknown): boolean {
  return statusOf(error) === 416;
}

/** @internal An error of a service that reports no error object of its own. */
export function serviceError(message: string, statusCode: number, code?: string, cause?: unknown): Error {
  return Object.assign(new Error(message, cause === undefined ? undefined : { cause }), {
    statusCode, ...(code === undefined ? {} : { code }),
  });
}

/** @internal What a caller sees of a failed request: the reason of an abort as it is, anything else as a HudiError. */
export function storageFailure(error: unknown, key: string, signal?: AbortSignal): unknown {
  if (signal?.aborted) {return signal.reason;}
  if (error instanceof HudiError) {return error;}
  const status = statusOf(error);
  const reason = `${reasonOf(error)}${status === undefined ? '' : ` (HTTP ${status})`}`;
  const subject = key || 'the table folder';
  return new HudiError('IO_FAILURE', `Storage request for ${subject} failed: ${reason}`, { cause: error });
}

function reasonOf(error: unknown): string {
  if (!(error instanceof Error)) {return String(error);}
  const code = isRecord(error) ? headerCodeOf(error) : undefined;
  const text = error.message || (typeof code === 'string' ? code : error.name);
  return error.cause instanceof Error && !text.includes(error.cause.message) ? `${text}: ${error.cause.message}` : text;
}

function knownVersion(version: string | undefined, key: string): string {
  if (version === undefined) {throw new HudiError('IO_FAILURE', `The storage returned no version tag for ${key}`);}
  return version;
}

function sizeAndTime({ size, modifiedAt }: { size: number; modifiedAt: number | undefined }): StorageStat {
  return modifiedAt === undefined ? { size } : { size, modifiedAt };
}

/** Older Hadoop connectors mark a folder with an empty `name_$folder$` object next to it. */
function isFileName(name: string, size: number): boolean {
  return name !== '' && !name.includes('/') && !(size === 0 && name.endsWith('_$folder$'));
}

/** @internal */
export function timeOf(value: unknown): number | undefined {
  const time = value instanceof Date ? value.getTime() : Date.parse(typeof value === 'string' ? value : '');
  return Number.isFinite(time) ? time : undefined;
}

/** @internal */
export function checkRange(range: ByteRange | undefined): void {
  if (!range) {return;}
  const { start, end } = range;
  if (!Number.isSafeInteger(start) || start < 0 || !(Number.isSafeInteger(end) || end === Infinity)) {
    throw invalid(`Invalid byte range: ${start} to ${end}`);
  }
}

/** @internal */
export function rangeHeader(range: ByteRange | undefined): string | undefined {
  return range && `bytes=${range.start}-${range.end === Infinity ? '' : range.end - 1}`;
}

/**
 * @internal Checks the body of an answer to a range request against its Content-Range header. A server that ignored the
 * range sent the whole file (`partial` is false), so the range is cut out here.
 */
export function cutRange(
  body: Uint8Array, range: ByteRange | undefined, partial: boolean, contentRange: string | null | undefined,
): Uint8Array {
  if (!range) {return body;}
  if (!partial) {return body.slice(range.start, range.end);}
  const [, first, last, total] = /^bytes (\d+)-(\d+)\/(\d+|\*)$/.exec(contentRange ?? '') ?? [];
  if (first === undefined) {return body;}
  const end = total === '*' ? Number(last) + 1 : Math.min(range.end, Number(total));
  if (Number(first) !== range.start || Number(last) + 1 !== end || body.length !== Math.max(0, end - range.start)) {
    throw Object.assign(new Error('The storage returned other bytes than the requested range'), { code: 'ECONNRESET' });
  }
  return body;
}

/** @internal */
export async function collect(chunks: AsyncIterable<unknown>): Promise<Uint8Array> {
  const parts: Uint8Array[] = [];
  let length = 0;
  for await (const chunk of chunks) {
    if (!(chunk instanceof Uint8Array)) {throw new TypeError('The storage returned text where bytes were expected');}
    parts.push(chunk);
    length += chunk.length;
  }
  const bytes = new Uint8Array(length);
  let offset = 0;
  for (const part of parts) {
    bytes.set(part, offset);
    offset += part.length;
  }
  return bytes;
}

/** @internal */
export function normalizePrefix(prefix = ''): string {
  return checkKey(prefix.replace(/^\/+|\/+$/g, ''));
}

/** @internal */
export function locationOf(root: string, prefix: string): string {
  return prefix === '' ? root : `${root}/${prefix}`;
}

/** @internal Splits `s3://bucket/folder`. Keys are not URL-encoded, so the folder is taken literally. */
export function parseBucketUri(
  uri: string, schemes: readonly string[],
): { readonly scheme: string; readonly bucket: string; readonly prefix: string } {
  const [, scheme, bucket, prefix] = /^([a-z][a-z\d]*):\/\/([^/]+)(.*)$/is.exec(uri) ?? [];
  if (scheme === undefined || bucket === undefined || !schemes.includes(scheme.toLowerCase())) {
    throw invalid(`Expected a location such as ${schemes[0]}://bucket/folder instead of ${JSON.stringify(uri)}`);
  }
  return { scheme: scheme.toLowerCase(), bucket, prefix: normalizePrefix(prefix) };
}

/** @internal For the `catch` of a dynamic SDK import. */
export function missingSdk(name: string): (cause: unknown) => never {
  return (cause) => {
    const message = `This storage needs ${name}. Install it with: npm install ${name}`;
    throw new HudiError('INVALID_OPERATION', message, { cause });
  };
}
