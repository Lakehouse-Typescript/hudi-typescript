import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { cp, mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { after, before, describe, test } from 'node:test';
import { setTimeout as pause } from 'node:timers/promises';
import { promisify } from 'node:util';
import { S3Client } from '@aws-sdk/client-s3';
import { ContainerClient } from '@azure/storage-blob';
import { Storage } from '@google-cloud/storage';
import { PassThroughClient } from 'google-auth-library';
import { AzureStorage } from '../dist/azure.js';
import { FileStorage } from '../dist/fs-storage.js';
import { GcsStorage } from '../dist/gcs.js';
import { HttpStorage } from '../dist/http-storage.js';
import { MemoryStorage } from '../dist/memory-storage.js';
import { R2BindingStorage, R2Storage } from '../dist/r2.js';
import { S3Storage } from '../dist/s3.js';
import { fakeAzure, fakeGcs, fakeR2Binding, fakeS3, fakeWebServer } from './cloud-fakes.mjs';
import { bytes, hasCode, readingContract, text, writingContract } from './storage-contract.mjs';

const credentials = { accessKeyId: 'key', secretAccessKey: 'secret' };
const PREFIX = 'lake/trips of 2026';

const s3Options = (url) => ({ endpoint: url, region: 'us-east-1', forcePathStyle: true, credentials });
const gcsConfig = (url) => ({ apiEndpoint: url, projectId: 'project', authClient: new PassThroughClient() });

/** Every object store with a fake behind it. A client of the user keeps repeating requests on its own. */
const clouds = {
  S3Storage: async (options) => {
    const fake = await fakeS3();
    return { fake, storage: new S3Storage(`s3://bucket/${PREFIX}`, { ...s3Options(fake.url), ...options }) };
  },
  'S3Storage with an existing client': async (options) => {
    const fake = await fakeS3();
    const client = new S3Client({ ...s3Options(fake.url), maxAttempts: 2 });
    return { fake, storage: new S3Storage({ client, bucket: 'bucket', prefix: PREFIX, ...options }) };
  },
  R2Storage: async (options) => {
    const fake = await fakeS3();
    const connection = { endpoint: fake.url, ...credentials, ...options };
    return { fake, storage: new R2Storage({ bucket: 'bucket', prefix: PREFIX, ...connection }) };
  },
  R2BindingStorage: (options) => {
    const fake = fakeR2Binding();
    return Promise.resolve({ fake, storage: new R2BindingStorage({ binding: fake.binding, prefix: PREFIX, ...options }) });
  },
  GcsStorage: async (options) => {
    const fake = await fakeGcs();
    return { fake, storage: new GcsStorage(`gs://bucket/${PREFIX}`, { config: gcsConfig(fake.url), ...options }) };
  },
  'GcsStorage with an existing client': async (options) => {
    const fake = await fakeGcs();
    const client = new Storage({ ...gcsConfig(fake.url), retryOptions: { autoRetry: false } });
    return { fake, storage: new GcsStorage({ client, bucket: 'bucket', prefix: PREFIX, ...options }) };
  },
  AzureStorage: async (options) => {
    const fake = await fakeAzure();
    const location = `${fake.url}/account/container/${PREFIX.split('/').map(encodeURIComponent).join('/')}?sv=1&sig=abc`;
    return { fake, storage: new AzureStorage(location, options) };
  },
  'AzureStorage with an existing client': async (options) => {
    const fake = await fakeAzure();
    const retryOptions = { retryDelayInMs: 20 };
    const containerClient = new ContainerClient(`${fake.url}/account/container`, undefined, { retryOptions });
    return { fake, storage: new AzureStorage({ containerClient, prefix: PREFIX, ...options }) };
  },
};

/** Small pages make every listing of the contract cross a page. */
const openCloud = (create) => async (files = []) => {
  const { fake, storage } = await create();
  fake.pageSize = 7;
  for (const [key, contents] of files) {await storage.replace(key, contents);}
  return { storage, close: () => fake.close?.() };
};

const openers = {
  MemoryStorage: (files = []) => Promise.resolve({ storage: new MemoryStorage('memory:/table', files) }),
  FileStorage: async (files = []) => {
    const folder = await mkdtemp(join(tmpdir(), 'hudi-storage-'));
    const storage = new FileStorage(folder, { syncWrites: false });
    for (const [key, contents] of files) {await storage.replace(key, contents);}
    return { storage, close: () => rm(folder, { recursive: true, force: true }) };
  },
  ...Object.fromEntries(Object.entries(clouds).map(([name, create]) => [name, openCloud(create)])),
};

const openHttp = (supports) => async (files) => {
  const web = await fakeWebServer(Object.fromEntries(files.map(([key, contents]) => [`/${PREFIX}/${key}`, contents])));
  web.supports = supports;
  const index = new MemoryStorage('memory:/index', files);
  const list = (directory) => index.list(directory);
  return { storage: new HttpStorage(`${web.url}/${PREFIX}/`, { list }), close: web.close };
};

for (const [name, open] of Object.entries(openers)) {
  readingContract(name, open);
  writingContract(name, open);
}
readingContract('HttpStorage', openHttp({}));
readingContract('HttpStorage without range requests', openHttp({ ranges: false }));
readingContract('HttpStorage without HEAD', openHttp({ head: false }));

describe('a neighbouring location', () => {
  for (const [name, create] of Object.entries(clouds)) {
    if (name.startsWith('R2Binding')) {continue;}
    test(`opens with the connection of ${name}`, async (t) => {
      const { fake, storage } = await create();
      t.after(() => fake.close?.());
      await storage.replace('a/b', bytes('1'));
      const { location } = storage;
      const folder = storage.at(`${location.replace(/\/$/u, '')}/a`);
      assert.equal(text(await folder.read('b')), '1');
    });
  }

  test('of a folder', async (t) => {
    const folder = await mkdtemp(join(tmpdir(), 'hudi-storage-'));
    t.after(() => rm(folder, { recursive: true, force: true }));
    await writeFile(join(folder, 'file'), 'x');
    assert.equal(text(await new FileStorage('/').at(folder).read('file')), 'x');
  });

  test('of another Azure account gets no credentials', () => {
    const storage = new AzureStorage('https://one.blob.core.windows.net/lake/trips?sig=secret');
    assert.throws(() => storage.at('https://two.blob.core.windows.net/lake/source'), /not in the storage account/u);
    assert.match(storage.at('abfss://other@one.dfs.core.windows.net/source').location, /one.*other.*source|other@one.*source/u);
  });
});

const busy = { status: 503 };
const broken = { status: 500 };
const lost = { lost: true };

describe('temporary failures', { concurrency: true }, () => {
  for (const [name, create] of Object.entries(clouds)) {
    const withFake = (check, options) => async () => {
      const { fake, storage } = await create(options);
      try {
        // The first conditional write asks an unknown S3 endpoint whether it honours conditions.
        await storage.create('warm up', bytes('1'));
        await storage.replaceVersion('warm up', bytes('2'), '"0"');
        await check(storage, fake);
      } finally {
        await fake.close?.();
      }
    };

    describe(name, { concurrency: true }, () => {
      test('repeats every kind of request', withFake(async (storage, fake) => {
        fake.fail('write', busy, broken);
        await storage.replace('dir/file', bytes('0123456789'));
        fake.fail('write', broken, busy);
        assert.equal(await storage.create('dir/other', bytes('1')), true);
        fake.fail('read', busy, broken);
        assert.equal(text(await storage.read('dir/file', { start: 2, end: 4 })), '23');
        fake.fail('read', lost, lost);
        assert.equal(text((await storage.readVersioned('dir/file')).contents), '0123456789');
        fake.fail('head', broken, busy, lost);
        assert.equal((await storage.stat('dir/file')).size, 10);
        fake.fail('list', busy, lost, broken);
        assert.equal((await storage.list('dir')).length, 2);
        fake.fail('delete', broken, lost);
        await storage.removeDirectory('dir');
        assert.deepEqual(await storage.list('dir'), []);
      }));

      test('reads again after a cut connection', withFake(async (storage, fake) => {
        const contents = Uint8Array.from({ length: 200_000 }, (_, index) => index % 251);
        await storage.replace('file', contents);
        fake.fail('read', { cut: true }, { cut: true });
        assert.deepEqual(await storage.read('file'), contents);
        fake.fail('read', { cut: true });
        assert.deepEqual(await storage.read('file', { start: 1000, end: 150_000 }), contents.slice(1000, 150_000));
      }));

      test('recognizes its own create when the answer is lost', withFake(async (storage, fake) => {
        for (const [index, faults] of [[lost], [{ lostStatus: 500 }], [{ lostStatus: 503 }, broken], [busy, lost]].entries()) {
          fake.fail('write', ...faults);
          assert.equal(await storage.create(`own/${index}`, new Uint8Array()), true);
          assert.equal(await storage.create(`own/${index}`, new Uint8Array()), false);
        }
        await storage.create('foreign', bytes('same'));
        for (const fault of [busy, broken, lost]) {
          fake.fail('write', fault);
          assert.equal(await storage.create('foreign', bytes('same')), false);
        }
      }));

      test('recognizes its own create when every answer is lost', withFake(async (storage, fake) => {
        fake.fail('write', lost, lost, lost, lost, lost, lost, lost, lost);
        assert.equal(await storage.create('own', bytes('1')), true);
        fake.faults.write = [];
        assert.equal(await storage.create('own', bytes('1')), false);
      }, { maxAttempts: 2 }));

      test('returns the version of a replacement whose answer is lost', withFake(async (storage, fake) => {
        let version;
        for (let round = 0; round < 3; round++) {
          fake.fail('write', lost);
          version = await storage.replaceVersion('lock', bytes(`round ${round}`), version);
          assert.equal(version, (await storage.readVersioned('lock')).version);
        }
        fake.fail('write', broken);
        assert.equal(await storage.replaceVersion('lock', bytes('x'), '"0"'), undefined);
        assert.equal(text(await storage.read('lock')), 'round 2');
      }));

      test('has one winner among racing writers in a bad network', withFake(async (storage, fake) => {
        fake.fail('write', lost, busy, { lostStatus: 500 }, lost, broken, lost, busy, lost, { lostStatus: 503 });
        fake.fail('head', busy, lost, broken);
        const won = await Promise.all(Array.from({ length: 20 }, () => storage.create('race', bytes('same'))));
        assert.equal(won.filter(Boolean).length, 1);
      }));

      test('gives up in the end, with the reason', withFake(async (storage, fake) => {
        fake.fail('write', ...Array.from({ length: 500 }, () => busy));
        await assert.rejects(storage.create('file', bytes('1')), (error) => {
          assert.equal(error.name, 'HudiError');
          assert.ok(error.cause instanceof Error);
          assert.match(error.message, /Storage request for file failed/);
          return hasCode('IO_FAILURE')(error);
        });
        if (!name.includes('client')) {assert.equal(fake.faults.write.length, 498);}
        fake.faults.write = [];
        assert.equal(await storage.stat('file'), undefined);
      }, { maxAttempts: 2 }));

      test('sends a request again that gets no answer', withFake(async (storage, fake) => {
        const silent = { silent: true };
        fake.fail('write', silent, silent);
        assert.equal(await storage.create('own', bytes('1')), true);
        fake.fail('read', silent);
        assert.equal(text(await storage.read('own')), '1');
        fake.fail('head', silent);
        assert.equal((await storage.stat('own')).size, 1);
        fake.fail('list', silent);
        assert.ok((await storage.list('')).some(({ name }) => name === 'own'));
      }, { requestTimeout: 300 }));

      test('stops when the caller aborts', withFake(async (storage, fake) => {
        const reason = new Error('No longer needed');
        await assert.rejects(storage.read('warm up', undefined, AbortSignal.abort(reason)), (error) => error === reason);
        fake.fail('list', ...Array.from({ length: 50 }, () => busy));
        const controller = new AbortController();
        const listing = storage.list('', controller.signal);
        await Promise.all([
          assert.rejects(listing, (error) => error === reason),
          pause(150).then(() => {controller.abort(reason);}),
        ]);
      }));
    });
  }
});

/** Opens a fake for a group of tests and hands it out through a function. */
function shared(open) {
  let fake;
  before(async () => {fake = await open();});
  after(() => fake.close());
  return () => fake;
}

describe('S3Storage', () => {
  const fake = shared(fakeS3);
  const open = (folder, options) => new S3Storage(`s3://bucket/${folder}`, { ...s3Options(fake().url), ...options });

  test('takes a location or a bucket with a prefix', () => {
    const location = (...from) => new S3Storage(...from).location;
    assert.equal(location('s3://bucket/lake/trips'), 's3://bucket/lake/trips');
    assert.equal(location('s3a://bucket/lake/trips/'), 's3a://bucket/lake/trips');
    assert.equal(location('s3://bucket'), 's3://bucket');
    assert.equal(location('s3://bucket/'), 's3://bucket');
    assert.equal(location('S3://Bucket/a%2Fb c#d?e'), 's3://Bucket/a%2Fb c#d?e');
    assert.equal(location({ bucket: 'bucket', prefix: '/lake/trips/' }), 's3://bucket/lake/trips');
    assert.equal(location({ bucket: 'bucket' }), 's3://bucket');
    assert.equal(new S3Storage('s3a://bucket/lake').bucket, 'bucket');
    for (const wrong of [
      'gs://bucket/x', '/bucket/x', 's3:///x', 's3://bucket/a/../b', { bucket: '' }, { bucket: 'b', prefix: '../x' },
    ]) {
      assert.throws(() => new S3Storage(wrong), hasCode('INVALID_ARGUMENT'));
    }
    assert.throws(() => new S3Storage('s3://bucket/x', { maxAttempts: 0 }), hasCode('INVALID_ARGUMENT'));
  });

  test('works on a whole bucket', async () => {
    const other = await fakeS3();
    const storage = new S3Storage({ bucket: 'bucket', ...s3Options(other.url) });
    await storage.replace('top', bytes('1'));
    await storage.replace('dir/file', bytes('1'));
    assert.deepEqual([...other.objects.keys()], ['top', 'dir/file']);
    assert.deepEqual((await storage.list('')).map(({ name }) => name).sort(), ['dir', 'top']);
    await storage.removeDirectory('dir');
    await assert.rejects(storage.removeDirectory(''), hasCode('INVALID_ARGUMENT'));
    assert.deepEqual([...other.objects.keys()], ['top']);
    await other.close();
  });

  test('removes a thousand files per request', async () => {
    const storage = open('batches');
    const contents = Buffer.from('1');
    for (let index = 0; index < 2300; index++) {
      fake().objects.set(`batches/dir/${index}`, { contents, etag: '"1"', time: 0, metadata: {} });
    }
    const sent = () => fake().requests.filter(({ kind }) => kind === 'delete').length;
    let before = sent();
    await storage.removeMany(Array.from({ length: 1500 }, (_, index) => `dir/${index}`));
    assert.equal(sent() - before, 2);
    assert.equal((await storage.list('dir')).length, 800);
    before = sent();
    await storage.removeDirectory('dir');
    assert.equal(sent() - before, 1);
    assert.deepEqual(await storage.list('dir'), []);
  });

  test('reports a file that S3 refuses to remove', async () => {
    const storage = open('refused');
    for (const key of ['a', 'b', 'c']) {await storage.replace(key, bytes('1'));}
    fake().protectedKeys = new Set(['refused/b']);
    await assert.rejects(storage.removeMany(['a', 'b', 'c']), (error) => {
      assert.match(error.message, /Access Denied: refused\/b/);
      return hasCode('IO_FAILURE')(error);
    });
  });

  test('does not take a missing bucket or a refused request for a missing file', async () => {
    const storage = new S3Storage('s3://other/table', s3Options(fake().url));
    await assert.rejects(storage.read('file'), hasCode('IO_FAILURE'));
    await assert.rejects(storage.list(''), hasCode('IO_FAILURE'));
    fake().fail('read', { status: 403, code: 'AccessDenied' });
    const before = fake().requests.length;
    await assert.rejects(open('table').read('file'), (error) => {
      assert.match(error.message, /AccessDenied message \(HTTP 403\)/);
      return hasCode('IO_FAILURE')(error);
    });
    assert.equal(fake().requests.length - before, 1);
  });

  test('understands the folder markers of other tools', async () => {
    const storage = open('markers');
    for (const key of ['dir/', 'dir/file', 'empty/', 'old_$folder$', 'dir/sub_$folder$']) {
      fake().objects.set(`markers/${key}`, { contents: Buffer.alloc(0), etag: '"1"', time: 0, metadata: {} });
    }
    assert.deepEqual(await storage.list(''), [
      { name: 'dir', directory: true, size: 0 }, { name: 'empty', directory: true, size: 0 },
    ]);
    assert.deepEqual((await storage.list('dir')).map(({ name }) => name), ['file']);
    await storage.removeDirectory('dir');
    assert.deepEqual((await storage.list('')).map(({ name }) => name), ['empty']);
  });

  test('lists names that XML cannot hold', async () => {
    const storage = open('control');
    const names = ['a\u0001b', 'line\nbreak', 'tab\t', ' padded '];
    for (const name of names) {await storage.create(`dir/${name}`, bytes('1'));}
    assert.deepEqual((await storage.list('dir')).map(({ name }) => name).sort(), [...names].sort());
  });

  test('cuts the range itself when the service ignores it', async () => {
    const storage = open('ranges');
    await storage.replace('file', bytes('0123456789'));
    fake().ignoreRanges = true;
    assert.equal(text(await storage.read('file', { start: 2, end: 5 })), '234');
    assert.equal(text(await storage.read('file', { start: 20, end: 50 })), '');
    fake().ignoreRanges = false;
  });

  test('checks an unknown endpoint once', async () => {
    const storage = open('checked');
    const before = fake().requests.length;
    await Promise.all(['a', 'b', 'c'].map((key) => storage.create(key, bytes('1'))));
    assert.deepEqual([...fake().objects.keys()].filter((key) => key.startsWith('checked/')).sort(),
      ['checked/.hoodie/.aux/.hudi-typescript-conditional-writes', 'checked/a', 'checked/b', 'checked/c']);
    assert.equal(fake().requests.length - before, 5);
    await open('checked').create('d', bytes('1'));
    assert.equal(fake().requests.length - before, 7);
  });

  test('refuses to commit to an endpoint without conditional writes', async () => {
    const old = await fakeS3({ ignoreConditions: true });
    const storage = new S3Storage('s3://bucket/table', s3Options(old.url));
    await storage.replace('file', bytes('1'));
    await assert.rejects(storage.create('file', bytes('2')), hasCode('UNSUPPORTED_FEATURE'));
    await assert.rejects(storage.create('file', bytes('2')), hasCode('UNSUPPORTED_FEATURE'));
    await assert.rejects(storage.replaceVersion('file', bytes('2'), '"0"'), hasCode('UNSUPPORTED_FEATURE'));
    assert.equal(text(await storage.read('file')), '1');
    await old.close();
  });

  test('sends nothing extra to AWS', async () => {
    const urls = [];
    const requestHandler = {
      handle: ({ method, protocol, hostname, path, headers }) => {
        urls.push(`${method} ${protocol}//${hostname}${path} ${headers['if-none-match']}`);
        return Promise.resolve({ response: { statusCode: 200, headers: { etag: '"1"' } } });
      },
    };
    const storage = new S3Storage('s3://bucket/table', { region: 'eu-west-1', credentials, config: { requestHandler } });
    assert.equal(await storage.create('city=a b/file', bytes('1')), true);
    assert.deepEqual(urls, ['PUT https://bucket.s3.eu-west-1.amazonaws.com/table/city%3Da%20b/file *']);
  });
});

describe('R2Storage', () => {
  test('reaches the account over its S3 API', async () => {
    const connection = { accountId: 'abc', ...credentials };
    assert.equal(new R2Storage('s3://bucket/trips/', connection).location, 's3://bucket/trips');
    assert.equal(new R2Storage('r2://bucket/trips', connection).location, 'r2://bucket/trips');
    assert.equal(new R2Storage({ bucket: 'bucket', prefix: 'trips', ...connection }).location, 's3://bucket/trips');
    assert.throws(() => new R2Storage({ bucket: 'bucket' }), hasCode('INVALID_ARGUMENT'));
    assert.throws(() => new R2Storage({ bucket: '', ...connection }), hasCode('INVALID_ARGUMENT'));
    assert.throws(() => new R2Storage({ bucket: 'bucket', accountId: 'abc', accessKeyId: 'key' }), hasCode('INVALID_ARGUMENT'));
    const fake = await fakeS3();
    const storage = new R2Storage('s3://bucket/trips', { endpoint: fake.url, ...credentials });
    await storage.create('file', bytes('1'));
    assert.deepEqual([...fake.objects.keys()], ['trips/file']);
    await fake.close();
  });

  test('names a bucket binding', () => {
    const { binding } = fakeR2Binding();
    assert.equal(new R2BindingStorage({ binding, bucket: 'tables', prefix: 'trips' }).location, 's3://tables/trips');
    assert.equal(new R2BindingStorage({ binding }).location, 's3://bucket');
    assert.throws(() => new R2BindingStorage({}), hasCode('INVALID_ARGUMENT'));
  });
});

describe('GcsStorage', () => {
  test('takes a location or a bucket with a prefix', () => {
    assert.equal(new GcsStorage('gs://bucket/lake/a%2Fb/').location, 'gs://bucket/lake/a%2Fb');
    assert.equal(new GcsStorage({ bucket: 'bucket', prefix: 'lake' }).location, 'gs://bucket/lake');
    assert.throws(() => new GcsStorage('s3://bucket/lake'), hasCode('INVALID_ARGUMENT'));
    assert.throws(() => new GcsStorage({ bucket: '' }), hasCode('INVALID_ARGUMENT'));
  });

  test('recognizes its own create when the client repeats requests by itself', async () => {
    const fake = await fakeGcs();
    const storage = new GcsStorage({ client: new Storage(gcsConfig(fake.url)), bucket: 'bucket', maxAttempts: 1 });
    fake.fail('write', { lostStatus: 503 });
    assert.equal(await storage.create('file', bytes('1')), true);
    assert.equal(fake.requests.filter(({ kind }) => kind === 'write').length, 2);
    assert.equal(await storage.create('file', bytes('1')), false);
    await fake.close();
  });

  test('does not take a refused request for a missing file', async () => {
    const fake = await fakeGcs();
    const storage = new GcsStorage('gs://bucket/table', { config: gcsConfig(fake.url) });
    for (const kind of ['read', 'head', 'list', 'write']) {fake.fail(kind, { status: 403 });}
    await assert.rejects(storage.read('file'), hasCode('IO_FAILURE'));
    await assert.rejects(storage.stat('file'), hasCode('IO_FAILURE'));
    await assert.rejects(storage.list(''), hasCode('IO_FAILURE'));
    await assert.rejects(storage.create('file', bytes('1')), hasCode('IO_FAILURE'));
    await assert.rejects(new GcsStorage('gs://other', { config: gcsConfig(fake.url) }).list(''), hasCode('IO_FAILURE'));
    await fake.close();
  });
});

describe('AzureStorage', () => {
  const fake = shared(fakeAzure);
  const open = (folder, options) => new AzureStorage(`${fake().url}/account/container/${folder}`, options);
  const blob = 'https://account.blob.core.windows.net';
  const lake = 'abfss://container@account.dfs.core.windows.net';
  const emulator = 'http://127.0.0.1:10000/devstoreaccount1';

  test('takes every form of location', () => {
    for (const [from, location] of [
      [`${lake}/lake/a%2Fb/`, `${lake}/lake/a%2Fb`],
      ['abfs://container@account.dfs.core.windows.net', 'abfs://container@account.dfs.core.windows.net'],
      ['wasbs://container@account.blob.core.windows.net/x', 'wasbs://container@account.blob.core.windows.net/x'],
      [`${blob}/container/lake/city%3Da%252Fb?sig=secret`, `${lake}/lake/city=a%2Fb`],
      [new URL('https://account.dfs.core.windows.net/container/'), lake],
      [`${emulator}/container/a%20b?sig=x`, `${emulator}/container/a%20b`],
      [{ containerUrl: `${blob}/container?sig=x`, prefix: 'a b' }, `${lake}/a b`],
      [{ containerClient: new ContainerClient(`${emulator}/container`), prefix: 'a b' }, `${emulator}/container/a%20b`],
      [{ connectionString: 'AccountName=account;AccountKey=a2V5==', container: 'container', prefix: 'x' }, `${lake}/x`],
      [{ connectionString: 'UseDevelopmentStorage=true', container: 'container' }, `${emulator}/container`],
    ]) {
      assert.equal(new AzureStorage(from).location, location);
    }
    for (const wrong of [
      's3://bucket/x', '/container/x', `${blob}/`, `${blob}/container/%`, 'abfss://account.dfs.core.windows.net/x',
      { containerUrl: `${blob}/container/x` }, { connectionString: 'AccountName=account', container: '' },
    ]) {
      assert.throws(() => new AzureStorage(wrong), hasCode('INVALID_ARGUMENT'));
    }
    assert.throws(() => new AzureStorage('https:/x?sig=secret'), ({ message }) => !message.includes('secret'));
  });

  test('connects with a connection string and sends the SAS token of a URL', async () => {
    const account = 'DefaultEndpointsProtocol=http;AccountName=account;AccountKey=a2V5';
    const connectionString = `${account};BlobEndpoint=${fake().url}/account;`;
    const storage = new AzureStorage({ connectionString, container: 'container', prefix: 'connected' });
    await storage.create('file', bytes('1'));
    assert.match(fake().requests.at(-1).headers.authorization, /^SharedKey account:/);
    const signed = new AzureStorage(`${fake().url}/account/container/connected?sv=1&sig=abc`);
    assert.equal(text(await signed.read('file')), '1');
    assert.match(fake().requests.at(-1).url, /[?&]sig=abc/);
  });

  test('sees folder blobs of Data Lake Storage as folders and removes them last', async () => {
    const storage = open('lake');
    const folder = { contents: Buffer.alloc(0), etag: '"1"', time: 0, metadata: { hdi_isfolder: 'true' } };
    for (const key of ['dir', 'dir/sub', 'dir/sub/deep', 'empty']) {fake().objects.set(`lake/${key}`, folder);}
    for (const key of ['dir/a', 'dir/sub/deep/b']) {await storage.create(key, bytes('1'));}
    assert.deepEqual(await storage.list(''), [
      { name: 'dir', directory: true, size: 0 }, { name: 'empty', directory: true, size: 0 },
    ]);
    assert.deepEqual((await storage.list('dir')).map(({ name, directory }) => [name, directory]), [['sub', true], ['a', false]]);
    assert.equal(await storage.stat('dir'), undefined);
    await assert.rejects(storage.read('dir'), hasCode('FILE_NOT_FOUND'));
    fake().foldersMustBeEmpty = true;
    await storage.removeDirectory('dir');
    assert.deepEqual([...fake().objects.keys()].filter((key) => key.startsWith('lake/')), ['lake/empty']);
  });

  test('does not take a missing container for a missing file', async () => {
    const storage = new AzureStorage(`${fake().url}/account/other/table`);
    await assert.rejects(storage.read('file'), hasCode('IO_FAILURE'));
    await assert.rejects(storage.stat('file'), hasCode('IO_FAILURE'));
    await assert.rejects(storage.list(''), hasCode('IO_FAILURE'));
  });
});

describe('HttpStorage', () => {
  const web = shared(() => fakeWebServer({ '/table/file': '0123456789', '/table/a b/é+%2F#': 'odd', '/table/empty': '' }));

  test('needs a web address and a lister, and only reads', async () => {
    assert.throws(() => new HttpStorage('ftp://example.com/x'), hasCode('INVALID_ARGUMENT'));
    assert.throws(() => new HttpStorage('https://user:password@example.com/x'), hasCode('INVALID_ARGUMENT'));
    const storage = new HttpStorage({ baseUrl: 'https://example.com/trips/?token=secret#x' });
    assert.equal(storage.location, 'https://example.com/trips');
    assert.equal(new HttpStorage(new URL('https://example.com')).location, 'https://example.com');
    await assert.rejects(storage.list(''), hasCode('INVALID_OPERATION'));
    assert.equal(storage.create, undefined);
    const failing = new HttpStorage('https://example.com', { list: () => Promise.reject(new Error('No index')) });
    await assert.rejects(failing.list('a'), hasCode('IO_FAILURE'));
  });

  test('sends the query string and fresh headers with every request', async () => {
    let calls = 0;
    const headers = () => Promise.resolve({ Authorization: `Bearer ${++calls}` });
    const storage = new HttpStorage(`${web().url}/table/?token=a%2Fb`, { headers });
    assert.equal(text(await storage.read('a b/é+%2F#')), 'odd');
    assert.equal((await storage.stat('file')).size, 10);
    const [first, second] = web().requests.slice(-2);
    assert.equal(first.url, '/table/a%20b/%C3%A9%2B%252F%23?token=a%2Fb');
    assert.deepEqual([first.headers.authorization, second.headers.authorization], ['Bearer 1', 'Bearer 2']);
  });

  test('keeps the headers to itself when a redirect leaves the server', async () => {
    const other = await fakeWebServer({ '/moved': '0123456789' });
    web().redirects = { '/table/near': '/table/file', '/table/far': `${other.url}/moved`, '/table/round': '/table/round' };
    const storage = new HttpStorage(`${web().url}/table`, { headers: { 'X-Key': 'secret' } });
    assert.equal(text(await storage.read('near', { start: 1, end: 3 })), '12');
    assert.equal(web().requests.at(-1).headers['x-key'], 'secret');
    assert.equal(text(await storage.read('far', { start: 1, end: 3 })), '12');
    assert.equal(other.requests.length, 1);
    assert.equal(other.requests[0].headers['x-key'], undefined);
    assert.equal(other.requests[0].headers.range, 'bytes=1-2');
    await assert.rejects(storage.read('round'), hasCode('IO_FAILURE'));
    await other.close();
  });

  test('finds the size without a useful answer to HEAD', async () => {
    const answers = [];
    const fetcher = function (...request) {
      assert.equal(this, undefined);
      assert.ok(request.length === 2);
      return Promise.resolve(answers.shift());
    };
    const storage = new HttpStorage('https://example.com/table', { fetch: fetcher });
    const modified = { 'Last-Modified': 'Tue, 14 Nov 2023 22:13:20 GMT' };
    answers.push(new Response(null, { headers: { 'Content-Length': '7', ...modified } }));
    assert.deepEqual(await storage.stat('file'), { size: 7, modifiedAt: 1_700_000_000_000 });
    answers.push(new Response(null, { headers: { 'Content-Length': '7', 'Content-Encoding': 'gzip' } }),
      new Response('0', { status: 206, headers: { 'Content-Range': 'bytes 0-0/12' } }));
    assert.deepEqual(await storage.stat('file'), { size: 12 });
    answers.push(new Response(null), new Response('0123'));
    assert.deepEqual(await storage.stat('file'), { size: 4 });
    answers.push(new Response(null, { status: 403 }), new Response(null, { status: 416 }));
    assert.deepEqual(await storage.stat('file'), { size: 0 });
    answers.push(new Response(null, { status: 403 }), new Response(null, { status: 403 }));
    await assert.rejects(storage.stat('file'), hasCode('IO_FAILURE'));
  });

  test('repeats a request after a temporary failure', async () => {
    const storage = new HttpStorage(`${web().url}/table`);
    web().fail('read', busy, lost, { cut: true });
    assert.equal(text(await storage.read('file')), '0123456789');
    web().fail('read', { cut: true }, broken);
    assert.equal(text(await storage.read('file', { start: 2, end: 9 })), '2345678');
    web().fail('head', busy, lost);
    assert.equal((await storage.stat('file')).size, 10);
    web().fail('read', busy, busy);
    await assert.rejects(new HttpStorage(`${web().url}/table`, { maxAttempts: 2 }).read('file'), hasCode('IO_FAILURE'));
    const reason = new Error('No longer needed');
    await assert.rejects(storage.read('file', undefined, AbortSignal.abort(reason)), (error) => error === reason);
  });

  test('rejects an answer with other bytes than the range', async () => {
    const answer = (body, contentRange) => () => Promise.resolve(new Response(body, {
      status: 206, headers: contentRange ? { 'Content-Range': contentRange } : {},
    }));
    const read = (fetcher) => new HttpStorage('https://example.com', { fetch: fetcher, maxAttempts: 1 })
      .read('file', { start: 2, end: 6 });
    assert.equal(text(await read(answer('2345', 'bytes 2-5/10'))), '2345');
    assert.equal(text(await read(answer('23', 'bytes 2-3/4'))), '23');
    assert.equal(text(await read(answer('2345', 'bytes 2-5/*'))), '2345');
    assert.equal(text(await read(answer('2345'))), '2345');
    await assert.rejects(read(answer('23', 'bytes 2-3/10')), hasCode('IO_FAILURE'));
    await assert.rejects(read(answer('0123', 'bytes 0-3/10')), hasCode('IO_FAILURE'));
    await assert.rejects(read(answer('234', 'bytes 2-5/10')), hasCode('IO_FAILURE'));
  });
});

test('names the package to install when an SDK is missing', async () => {
  const folder = await mkdtemp(join(tmpdir(), 'hudi-no-sdk-'));
  try {
    await cp(new URL('../dist/', import.meta.url), join(folder, 'dist'), { recursive: true });
    await writeFile(join(folder, 'package.json'), '{"type":"module"}');
    await writeFile(join(folder, 'main.js'), `
      import { S3Storage } from './dist/s3.js';
      import { R2Storage } from './dist/r2.js';
      import { GcsStorage } from './dist/gcs.js';
      import { AzureStorage } from './dist/azure.js';
      for (const storage of [new S3Storage('s3://b/t'), new R2Storage('r2://b/t', { accountId: 'a' }), new GcsStorage('gs://b/t'),
        new AzureStorage('abfss://c@a.dfs.core.windows.net/t')]) {
        await storage.read('file').catch(({ code, message }) => {console.log(code, message);});
      }`);
    const { stdout } = await promisify(execFile)(process.execPath, [join(folder, 'main.js')]);
    const line = (name) => `INVALID_OPERATION This storage needs ${name}. Install it with: npm install ${name}\n`;
    const names = ['@aws-sdk/client-s3', '@aws-sdk/client-s3', '@google-cloud/storage', '@azure/storage-blob'];
    assert.equal(stdout, names.map(line).join(''));
  } finally {
    await rm(folder, { recursive: true, force: true });
  }
});
