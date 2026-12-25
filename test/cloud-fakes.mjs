import { createHash, randomUUID } from 'node:crypto';
import { createServer } from 'node:http';
import { CRC32C } from '@google-cloud/storage';

/**
 * Starts a local server that keeps its objects in memory. `faults` holds what goes wrong next, by kind of request:
 * `{ status }` refuses a request, `{ lost: true }` carries it out and drops the connection instead of answering,
 * `{ silent: true }` carries it out and leaves the connection open without an answer,
 * `{ lostStatus }` carries it out and answers with an error, and `{ cut: true }` stops in the middle of the body.
 */
async function startServer(kindOf, handle, errorBody = () => '') {
  const state = { faults: {}, requests: [], objects: new Map(), pageSize: 1000 };
  const server = createServer((request, response) => {
    void (async () => {
      const chunks = [];
      for await (const chunk of request) {chunks.push(chunk);}
      const url = new URL(request.url, 'http://fake');
      const kind = kindOf(request, url);
      state.requests.push({ kind, method: request.method, url: request.url, headers: request.headers });
      const fault = state.faults[kind]?.shift();
      if (fault?.status) {
        response.writeHead(fault.status, { 'content-type': 'application/xml' });
        response.end(request.method === 'HEAD' ? undefined : errorBody(fault.status, fault.code ?? 'SlowDown'));
        return;
      }
      const answer = await handle({ request, url, kind, state, body: Buffer.concat(chunks) });
      if (fault?.lost) {response.destroy(); return;}
      if (fault?.silent) {return;}
      if (fault?.lostStatus) {
        response.writeHead(fault.lostStatus, { 'content-type': 'application/xml' });
        response.end(errorBody(fault.lostStatus, 'InternalError'));
        return;
      }
      const body = Buffer.from(answer.body ?? '');
      response.writeHead(answer.status ?? 200, { 'content-length': body.length, ...answer.headers });
      if (fault?.cut) {
        response.write(body.subarray(0, body.length >> 1), () => {response.destroy();});
        return;
      }
      response.end(request.method === 'HEAD' ? undefined : body);
    })().catch((error) => {
      console.error(error);
      response.destroy();
    });
  });
  await new Promise((ready) => {server.listen(0, '127.0.0.1', ready);});
  return Object.assign(state, {
    url: `http://127.0.0.1:${server.address().port}`,
    fail(kind, ...faults) {(state.faults[kind] ??= []).push(...faults);},
    close() {
      server.closeAllConnections();
      return new Promise((closed) => {server.close(closed);});
    },
  });
}

/** One page of keys and folders in the byte order of all object stores. The token is the last name of the page before. */
function listPage(objects, { prefix = '', delimiter = '', token, pageSize }) {
  const names = new Map();
  for (const [key, object] of objects) {
    if (!key.startsWith(prefix)) {continue;}
    const cut = delimiter ? key.indexOf(delimiter, prefix.length) : -1;
    if (cut < 0) {names.set(key, { key, ...object });} else {names.set(key.slice(0, cut + 1), undefined);}
  }
  const last = token === undefined ? undefined : Buffer.from(token, 'base64url').toString();
  const rest = [...names].filter(([name]) => last === undefined || Buffer.compare(Buffer.from(name), Buffer.from(last)) > 0)
    .sort(([a], [b]) => Buffer.compare(Buffer.from(a), Buffer.from(b)));
  const page = rest.slice(0, pageSize);
  return {
    objects: page.filter(([, object]) => object).map(([, object]) => object),
    folders: page.filter(([, object]) => !object).map(([name]) => name),
    next: rest.length > page.length ? Buffer.from(page.at(-1)[0]).toString('base64url') : undefined,
  };
}

/** Status, headers and body of a download, with the range rules every store follows. */
function download(contents, header) {
  const [, first, last] = /^bytes=(\d+)-(\d*)$/.exec(header ?? '') ?? [];
  if (first === undefined) {return { status: 200, headers: {}, body: contents };}
  const start = Number(first);
  const end = Math.min(last === '' ? Infinity : Number(last) + 1, contents.length);
  if (start >= contents.length) {return { status: 416, headers: { 'content-range': `bytes */${contents.length}` } };}
  return {
    status: 206,
    headers: { 'content-range': `bytes ${start}-${end - 1}/${contents.length}` },
    body: contents.subarray(start, end),
  };
}

const escapeXml = (text) => String(text).replaceAll('&', '&amp;').replaceAll('<', '&lt;').replaceAll('>', '&gt;');
const unescapeXml = (text) => text
  .replace(/&#x([\da-f]+);/gi, (_, code) => String.fromCodePoint(Number.parseInt(code, 16)))
  .replace(/&#(\d+);/g, (_, code) => String.fromCodePoint(Number(code)))
  .replaceAll('&lt;', '<').replaceAll('&gt;', '>').replaceAll('&quot;', '"').replaceAll('&apos;', "'").replaceAll('&amp;', '&');
const md5 = (bytes) => createHash('md5').update(bytes).digest('hex');
const metadataOf = (headers, start) => Object.fromEntries(Object.entries(headers)
  .filter(([name]) => name.startsWith(start)).map(([name, value]) => [name.slice(start.length), value]));

/** The part of the S3 protocol that the storage uses. `ignoreConditions` makes it an old S3-compatible service. */
export async function fakeS3({ ignoreConditions = false } = {}) {
  const errorBody = (_, code) => `<?xml version="1.0"?><Error><Code>${code}</Code><Message>${code} message</Message></Error>`;
  const failure = (status, code) => ({ status, body: errorBody(status, code), headers: { 'content-type': 'application/xml' } });
  const kindOf = ({ method }, url) => (method === 'GET' && url.searchParams.has('list-type') ? 'list'
    : method === 'POST' ? 'delete' : { PUT: 'write', GET: 'read', HEAD: 'head', DELETE: 'delete' }[method]);
  return startServer(kindOf, ({ request, url, kind, state, body }) => {
    const { objects } = state;
    const { headers } = request;
    if (!headers.authorization?.startsWith('AWS4-HMAC-SHA256 ')) {return failure(403, 'AccessDenied');}
    const [bucket, ...path] = url.pathname.slice(1).split('/');
    const key = path.map(decodeURIComponent).join('/');
    if (decodeURIComponent(bucket) !== 'bucket') {return failure(404, 'NoSuchBucket');}
    if (kind === 'list') {
      const query = url.searchParams;
      const encode = query.get('encoding-type') === 'url'
        ? (name) => encodeURIComponent(name).replaceAll('%2F', '/').replaceAll('%20', '+') : escapeXml;
      const page = listPage(objects, {
        prefix: query.get('prefix') ?? '', delimiter: query.get('delimiter') ?? '',
        token: query.get('continuation-token') ?? undefined, pageSize: state.pageSize,
      });
      return {
        headers: { 'content-type': 'application/xml' },
        body: `<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><Name>bucket</Name>
          <IsTruncated>${page.next !== undefined}</IsTruncated>
          ${query.has('encoding-type') ? '<EncodingType>url</EncodingType>' : ''}
          ${page.next === undefined ? '' : `<NextContinuationToken>${page.next}</NextContinuationToken>`}
          ${page.objects.map((object) => `<Contents><Key>${encode(object.key)}</Key><Size>${object.contents.length}</Size>
            <LastModified>${new Date(object.time).toISOString()}</LastModified></Contents>`).join('')}
          ${page.folders.map((folder) => `<CommonPrefixes><Prefix>${encode(folder)}</Prefix></CommonPrefixes>`).join('')}
          </ListBucketResult>`,
      };
    }
    if (request.method === 'POST') {
      const keys = [...body.toString().matchAll(/<Key>([^<]*)<\/Key>/g)].map(([, name]) => unescapeXml(name));
      if (keys.length > 1000) {return failure(400, 'MalformedXML');}
      if (!headers['content-md5'] && !headers['x-amz-checksum-crc32']) {return failure(400, 'MissingContentMD5');}
      const errors = keys.filter((name) => state.protectedKeys?.has(name));
      for (const name of keys) {if (!errors.includes(name)) {objects.delete(name);}}
      return {
        headers: { 'content-type': 'application/xml' },
        body: `<?xml version="1.0"?><DeleteResult>${errors.map((name) => `<Error><Key>${escapeXml(name)}</Key>
          <Code>AccessDenied</Code><Message>Access Denied</Message></Error>`).join('')}</DeleteResult>`,
      };
    }
    const object = objects.get(key);
    if (request.method === 'PUT') {
      if (!ignoreConditions) {
        if (headers['if-none-match'] === '*' && object) {return failure(412, 'PreconditionFailed');}
        if (headers['if-match'] && !object) {return failure(404, 'NoSuchKey');}
        if (headers['if-match'] && headers['if-match'] !== object.etag) {return failure(412, 'PreconditionFailed');}
      }
      const etag = `"${md5(body)}"`;
      objects.set(key, { contents: body, etag, time: Date.now(), metadata: metadataOf(headers, 'x-amz-meta-') });
      return { headers: { etag } };
    }
    if (request.method === 'DELETE') {
      objects.delete(key);
      return { status: 204 };
    }
    if (!object) {return request.method === 'HEAD' ? { status: 404 } : failure(404, 'NoSuchKey');}
    const answer = download(object.contents, state.ignoreRanges ? undefined : headers.range);
    if (answer.status === 416) {return failure(416, 'InvalidRange');}
    return {
      ...answer,
      headers: {
        ...answer.headers, etag: object.etag, 'last-modified': new Date(object.time).toUTCString(),
        ...Object.fromEntries(Object.entries(object.metadata).map(([name, value]) => [`x-amz-meta-${name}`, value])),
      },
    };
  }, errorBody);
}

/** The part of the Blob service that the storage uses, at `/account/container`. */
export async function fakeAzure() {
  const errorBody = (_, code) => `<?xml version="1.0"?><Error><Code>${code}</Code><Message>${code} message</Message></Error>`;
  const failure = (status, code) => ({
    status, body: errorBody(status, code), headers: { 'content-type': 'application/xml', 'x-ms-error-code': code },
  });
  let versions = 0;
  const kindOf = ({ method }, url) => (url.searchParams.get('comp') === 'list' ? 'list'
    : { PUT: 'write', GET: 'read', HEAD: 'head', DELETE: 'delete' }[method]);
  return startServer(kindOf, ({ request, url, kind, state, body }) => {
    const { objects } = state;
    const { headers, method } = request;
    const [account, container, ...path] = url.pathname.slice(1).split('/');
    if (account !== 'account' || container !== 'container') {return failure(404, 'ContainerNotFound');}
    const key = decodeURIComponent(path.join('/'));
    if (kind === 'list') {
      const query = url.searchParams;
      const page = listPage(objects, {
        prefix: query.get('prefix') ?? '', delimiter: query.get('delimiter') ?? '',
        token: query.get('marker') ?? undefined, pageSize: state.pageSize,
      });
      const fields = (values) => Object.entries(values)
        .map(([name, value]) => `<${name}>${escapeXml(value)}</${name}>`).join('');
      return {
        headers: { 'content-type': 'application/xml' },
        body: `<?xml version="1.0" encoding="utf-8"?><EnumerationResults ContainerName="container"><Blobs>${
          page.objects.map((object) => `<Blob><Name>${escapeXml(object.key)}</Name><Properties>
            <Last-Modified>${new Date(object.time).toUTCString()}</Last-Modified><Etag>${escapeXml(object.etag)}</Etag>
            <Content-Length>${object.contents.length}</Content-Length><BlobType>BlockBlob</BlobType></Properties>
            <Metadata>${fields(object.metadata)}</Metadata>
            </Blob>`).join('')}${
          page.folders.map((folder) => `<BlobPrefix><Name>${escapeXml(folder)}</Name></BlobPrefix>`).join('')
        }</Blobs><NextMarker>${page.next ?? ''}</NextMarker></EnumerationResults>`,
      };
    }
    const object = objects.get(key);
    if (method === 'PUT') {
      if (headers['if-none-match'] === '*' && object) {return failure(409, 'BlobAlreadyExists');}
      if (headers['if-match'] && headers['if-match'] !== object?.etag) {return failure(412, 'ConditionNotMet');}
      const etag = `"0x${(++versions).toString(16).toUpperCase()}"`;
      objects.set(key, { contents: body, etag, time: Date.now(), metadata: metadataOf(headers, 'x-ms-meta-') });
      return { status: 201, headers: { etag, 'last-modified': new Date().toUTCString() } };
    }
    if (!object) {return failure(404, 'BlobNotFound');}
    if (method === 'DELETE') {
      if (state.foldersMustBeEmpty && [...objects.keys()].some((name) => name.startsWith(`${key}/`))) {
        return failure(409, 'DirectoryIsNotEmpty');
      }
      objects.delete(key);
      return { status: 202 };
    }
    const answer = download(object.contents, headers['x-ms-range'] ?? headers.range);
    if (answer.status === 416) {return failure(416, 'InvalidRange');}
    return {
      ...answer,
      headers: {
        ...answer.headers, etag: object.etag, 'last-modified': new Date(object.time).toUTCString(), 'x-ms-blob-type': 'BlockBlob',
        ...Object.fromEntries(Object.entries(object.metadata).map(([name, value]) => [`x-ms-meta-${name}`, value])),
      },
    };
  }, errorBody);
}

/** The part of the JSON API of Google Cloud Storage that the storage uses. */
export async function fakeGcs() {
  const errorBody = (code, message) => JSON.stringify({ error: { code, message, errors: [{ message, reason: message }] } });
  const failure = (status, message) => ({
    status, body: errorBody(status, message), headers: { 'content-type': 'application/json' },
  });
  const json = (value) => ({ body: JSON.stringify(value), headers: { 'content-type': 'application/json' } });
  let generations = Date.now() * 1000;
  const kindOf = ({ method }, url) => (method === 'POST' ? 'write' : method === 'DELETE' ? 'delete'
    : url.pathname.endsWith('/o') ? 'list' : url.searchParams.get('alt') === 'media' ? 'read' : 'head');
  const resource = (object) => ({
    kind: 'storage#object', name: object.key, bucket: 'bucket', size: String(object.contents.length),
    generation: object.generation, updated: new Date(object.time).toISOString(), metadata: object.metadata, crc32c: object.crc32c,
  });
  return startServer(kindOf, ({ request, url, kind, state, body }) => {
    const { objects } = state;
    const query = url.searchParams;
    const [, bucket, name] = /\/storage\/v1\/b\/([^/]+)\/o(?:\/(.+))?$/.exec(url.pathname) ?? [];
    if (bucket !== 'bucket') {return failure(404, 'The specified bucket does not exist.');}
    if (kind === 'list') {
      const page = listPage(objects, {
        prefix: query.get('prefix') ?? '', delimiter: query.get('delimiter') ?? '',
        token: query.get('pageToken') ?? undefined, pageSize: state.pageSize,
      });
      return json({
        kind: 'storage#objects', nextPageToken: page.next, items: page.objects.map(resource), prefixes: page.folders,
      });
    }
    if (kind === 'write') {
      const boundary = /boundary="?([^";]+)"?/.exec(request.headers['content-type'])[1];
      const text = body.toString('latin1');
      const parts = text.split(`--${boundary}`).slice(1, -1).map((part) => {
        const start = part.indexOf('\r\n\r\n') + 4;
        return Buffer.from(part.slice(start, -2), 'latin1');
      });
      const settings = JSON.parse(parts[0].toString());
      const checksum = new CRC32C();
      checksum.update(parts[1]);
      if (settings.crc32c !== checksum.toString()) {return failure(400, 'The checksum does not match');}
      const key = query.get('name') ?? settings.name;
      const current = objects.get(key);
      const expected = query.get('ifGenerationMatch');
      if (expected !== null && expected !== (current?.generation ?? '0')) {
        return failure(412, 'At least one of the pre-conditions you specified did not hold.');
      }
      const object = {
        key, contents: parts[1], generation: String(++generations), time: Date.now(), metadata: settings.metadata,
        crc32c: checksum.toString(),
      };
      objects.set(key, object);
      return json(resource(object));
    }
    const key = decodeURIComponent(name);
    const object = objects.get(key);
    if (!object) {return failure(404, `No such object: bucket/${key}`);}
    if (kind === 'delete') {
      objects.delete(key);
      return { status: 204 };
    }
    if (kind === 'head') {return json(resource(object));}
    const answer = download(object.contents, request.headers.range);
    if (answer.status === 416) {return failure(416, 'Request range not satisfiable');}
    return {
      ...answer,
      headers: {
        ...answer.headers, 'x-goog-generation': object.generation, 'x-goog-stored-content-encoding': 'identity',
        'x-goog-hash': `crc32c=${object.crc32c}`,
      },
    };
  }, errorBody);
}

/** The bucket binding of a Worker, with the error messages of the real one. */
export function fakeR2Binding() {
  const objects = new Map();
  const faults = {};
  const state = { objects, faults, pageSize: 1000, fail(kind, ...next) {(faults[kind] ??= []).push(...next);} };
  const describe = (key, { contents, etag, time, metadata }) => ({
    key, size: contents.length, etag, uploaded: new Date(time), customMetadata: metadata,
  });
  const respond = async (kind, action) => {
    const fault = faults[kind]?.shift();
    if (fault?.status) {throw new Error(`${kind}: We encountered an internal error. Please try again. (10001)`);}
    await new Promise(setImmediate);
    const answer = action();
    if (fault) {throw Object.assign(new Error('Network connection lost.'), { retryable: true });}
    return answer;
  };
  const binding = {
    head: (key) => respond('head', () => (objects.has(key) ? describe(key, objects.get(key)) : null)),
    get: (key, { range } = {}) => respond('read', () => {
      const object = objects.get(key);
      if (!object) {return null;}
      const { length } = object.contents;
      if (range && range.offset > length) {throw new Error('get: The requested range is not satisfiable (10039)');}
      if (range && range.offset === length) {throw new Error('get: Unspecified error (0)');}
      const body = object.contents.slice(range?.offset ?? 0, range?.length === undefined ? length : range.offset + range.length);
      return { ...describe(key, object), arrayBuffer: () => Promise.resolve(body.buffer) };
    }),
    put: (key, value, { onlyIf, customMetadata = {} } = {}) => respond('write', () => {
      const current = objects.get(key);
      if (onlyIf?.etagMatches?.includes('"')) {throw new TypeError('Conditional ETag should not be wrapped in quotes');}
      if (onlyIf instanceof Headers ? onlyIf.get('If-None-Match') === '*' && current
        : onlyIf && onlyIf.etagMatches !== current?.etag) {return null;}
      objects.set(key, { contents: value.slice(), etag: md5(value), time: Date.now(), metadata: customMetadata, id: randomUUID() });
      return describe(key, objects.get(key));
    }),
    delete: (keys) => respond('delete', () => {
      if (keys.length > 1000) {throw new Error('delete: Too many keys (10029)');}
      for (const key of keys) {objects.delete(key);}
    }),
    list: ({ prefix, delimiter, cursor } = {}) => respond('list', () => {
      const page = listPage(objects, { prefix, delimiter, token: cursor, pageSize: state.pageSize });
      return {
        objects: page.objects.map((object) => describe(object.key, object)),
        delimitedPrefixes: page.folders,
        truncated: page.next !== undefined,
        ...(page.next === undefined ? {} : { cursor: page.next }),
      };
    }),
  };
  return Object.assign(state, { binding });
}

/** A plain web server. `supports` turns off what some servers and CDNs do not offer. */
export async function fakeWebServer(files = {}) {
  const server = await startServer(({ method }) => (method === 'HEAD' ? 'head' : 'read'), ({ request, url, state }) => {
    const { supports } = state;
    const target = state.redirects?.[url.pathname];
    if (target) {return { status: 302, headers: { location: target } };}
    if (request.method === 'HEAD' && supports.head === false) {return { status: 405 };}
    const contents = state.objects.get(decodeURIComponent(url.pathname));
    if (!contents) {return { status: 404, body: 'Not here' };}
    const answer = download(contents, supports.ranges === false ? undefined : request.headers.range);
    return { ...answer, headers: { ...answer.headers, 'last-modified': new Date(1_700_000_000_000).toUTCString() } };
  });
  for (const [path, contents] of Object.entries(files)) {server.objects.set(path, Buffer.from(contents));}
  server.supports = {};
  return server;
}
