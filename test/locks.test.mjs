import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { describe, test } from 'node:test';
import { FileStorage } from '../dist/fs-storage.js';
import { Heartbeat, isAbandoned } from '../dist/heartbeat.js';
import { acquireLock, InProcessLockProvider } from '../dist/locks.js';
import { Markers, readMarkers, removeMarkers } from '../dist/markers.js';
import { MemoryStorage } from '../dist/memory-storage.js';
import { Settings } from '../dist/settings.js';
import { TableConfig } from '../dist/table-config.js';

const config = new TableConfig(new Map([
  ['hoodie.table.name', 't'], ['hoodie.table.type', 'COPY_ON_WRITE'], ['hoodie.table.version', '9'], ['hoodie.table.timeline.timezone', 'UTC'],
]));
const settings = (more = {}) => new Settings(config, new Map(Object.entries(more)));
const lockPath = '.hoodie/.locks/table_lock.json';
const text = (bytes) => new TextDecoder().decode(bytes);

async function withFolder(task) {
  const folder = await mkdtemp(join(tmpdir(), 'hudi-lock-'));
  try {await task(folder);} finally {await rm(folder, { recursive: true, force: true });}
}

describe('locks', () => {
  test('writes the lock file of Hudi and marks it expired on release', async () => {
    const storage = new MemoryStorage('memory:/one');
    const lock = await acquireLock(storage, settings());
    const held = JSON.parse(text(await storage.read(lockPath)));
    assert.deepEqual(Object.keys(held), ['expired', 'validUntil', 'owner']);
    assert.equal(held.expired, false);
    assert.ok(held.validUntil > Date.now() + 50_000);
    assert.equal(lock.isHeld(), true);
    await lock.release();
    assert.equal(lock.isHeld(), false);
    assert.equal(JSON.parse(text(await storage.read(lockPath))).expired, true);
  });

  test('waits for a valid lock of another writer and takes an expired one', async () => {
    const storage = new MemoryStorage('memory:/two');
    const put = (validUntil, expired = false) => storage.replace(lockPath, new TextEncoder().encode(JSON.stringify({ expired, validUntil, owner: 'spark' })));
    await put(Date.now() + 60_000);
    await assert.rejects(acquireLock(storage, settings({ 'hoodie.write.lock.wait_time_ms': '50' })), { code: 'LOCK_TIMEOUT' });
    await put(Date.now() + 60_000, true);
    await (await acquireLock(storage, settings())).release();
    await put(Date.now() - 5_000);
    await (await acquireLock(storage, settings())).release();
  });

  test('gives the lock to one writer at a time', async () => {
    for (const options of [{}, { 'hoodie.write.lock.provider': 'org.apache.hudi.client.transaction.lock.InProcessLockProvider' },
      { 'hoodie.write.lock.provider': 'org.apache.hudi.client.transaction.lock.FileSystemBasedLockProvider' }]) {
      const storage = new MemoryStorage('memory:/three');
      let inside = 0;
      await Promise.all(Array.from({ length: 20 }, async () => {
        const lock = await acquireLock(storage, settings(options));
        assert.equal(++inside, 1);
        await new Promise((wake) => {setTimeout(wake, 1);});
        inside--;
        await lock.release();
      }));
    }
  });

  test('stops waiting when the signal aborts, and lets the next one in', async () => {
    const storage = new MemoryStorage('memory:/four');
    const first = await acquireLock(storage, settings());
    const abort = new AbortController();
    const second = acquireLock(storage, settings(), undefined, abort.signal);
    const third = acquireLock(storage, settings());
    abort.abort(new Error('enough'));
    await assert.rejects(second, /enough/);
    await first.release();
    await (await third).release();
  });

  test('uses a provider of the caller', async () => {
    const provider = new InProcessLockProvider();
    const lock = await acquireLock(new MemoryStorage('memory:/five'), settings(), provider);
    assert.equal(lock.isHeld(), true);
    await lock.release();
    await assert.rejects(acquireLock(new MemoryStorage(), settings({ 'hoodie.write.lock.provider': 'org.apache.hudi.client.transaction.lock.ZookeeperBasedLockProvider' })),
      { code: 'UNSUPPORTED_FEATURE' });
  });

  test('keeps processes apart and takes over from a killed one', async () => {
    await withFolder(async (folder) => {
      await writeFile(join(folder, 'count'), '0');
      const script = `
        import { readFile, writeFile } from 'node:fs/promises';
        const [{ FileStorage }, { acquireLock }, { Settings }, { TableConfig }] = await Promise.all(['fs-storage', 'locks', 'settings', 'table-config']
          .map((name) => import(new URL('../dist/' + name + '.js', ${JSON.stringify(import.meta.url)}))));
        const [folder, rounds, stay] = process.argv.slice(2);
        const storage = new FileStorage(folder);
        const settings = new Settings(new TableConfig(new Map(${JSON.stringify([['hoodie.table.name', 't'], ['hoodie.table.type', 'COPY_ON_WRITE'], ['hoodie.table.version', '9']])})));
        for (let round = 0; round < Number(rounds); round++) {
          const lock = await acquireLock(storage, settings);
          if (stay) {console.log('held'); setInterval(() => undefined, 1000); await new Promise(() => undefined);}
          const count = Number(await readFile(folder + '/count', 'utf8'));
          await new Promise((wake) => {setTimeout(wake, 1);});
          await writeFile(folder + '/count', String(count + 1));
          await lock.release();
        }`;
      const file = join(folder, 'writer.mjs');
      await writeFile(file, script);
      const start = (...args) => spawn(process.execPath, [file, folder, ...args], { stdio: ['ignore', 'pipe', 'inherit'] });
      const ended = (child) => new Promise((resolve) => {child.on('exit', resolve);});
      const codes = await Promise.all(Array.from({ length: 4 }, () => ended(start('10'))));
      assert.deepEqual(codes, [0, 0, 0, 0]);
      assert.equal(await readFile(join(folder, 'count'), 'utf8'), '40');
      const dead = start('1', 'stay');
      await new Promise((resolve) => {dead.stdout.once('data', resolve);});
      const gone = ended(dead);
      dead.kill('SIGKILL');
      await gone;
      const began = Date.now();
      await (await acquireLock(new FileStorage(folder), settings())).release();
      assert.ok(Date.now() - began < 5_000);
    });
  });
});

describe('heartbeats and markers', () => {
  test('a write with a fresh heartbeat is not abandoned', async () => {
    const storage = new MemoryStorage();
    const instant = { time: '20200101000000000' };
    assert.equal(await isAbandoned(storage, instant, settings()), true);
    const heartbeat = await Heartbeat.start(storage, instant.time, settings());
    assert.equal(await isAbandoned(storage, instant, settings()), false);
    assert.equal(heartbeat.isExpired, false);
    await heartbeat.stop();
    assert.deepEqual(storage.keys(), []);
  });

  test('reads markers of this package, of Spark and of hudi-rs', async () => {
    const storage = new MemoryStorage();
    const markers = new Markers(storage, '1');
    assert.equal(await readMarkers(storage, '1'), undefined);
    await markers.add([{ path: 'p=1/a.parquet', kind: 'CREATE' }, { path: 'b.parquet', kind: 'MERGE' }]);
    await markers.add([{ path: 'p=1/.c.log.1_0-0-0', kind: 'APPEND' }]);
    await storage.replace('.hoodie/.temp/1/p=2/d.parquet.marker.CREATE', new Uint8Array());
    const found = await readMarkers(storage, '1');
    assert.deepEqual(found.map(({ path, kind }) => `${kind} ${path}`).sort(),
      ['APPEND p=1/.c.log.1_0-0-0', 'CREATE p=1/a.parquet', 'CREATE p=2/d.parquet', 'MERGE b.parquet']);
    await removeMarkers(storage, '1');
    assert.deepEqual(storage.keys(), []);
  });
});
