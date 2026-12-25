import assert from 'node:assert/strict';
import { describe, test } from 'node:test';
import { commitMetadata, decodeInstantFile, parseCommitMetadata } from '../dist/commit-metadata.js';
import { HudiCommitConflictError } from '../dist/errors.js';
import { MemoryStorage } from '../dist/memory-storage.js';
import { TableConfig } from '../dist/table-config.js';
import { encodeCommit, encodeInstantFile, noCommitDetails, TimelineWriter } from '../dist/timeline-write.js';
import { loadTimeline } from '../dist/timeline.js';

const config = new TableConfig(new Map([['hoodie.table.name', 't'], ['hoodie.table.version', '9'], ['hoodie.table.timeline.timezone', 'UTC']]));
const stat = {
  fileId: 'f-0', path: 'p=1/f-0_0-0-0_1.parquet', partitionPath: 'p=1', numWrites: 3, numDeletes: 1, numUpdateWrites: 2, numInserts: 1,
  totalWriteBytes: 2 ** 40, fileSizeInBytes: 2 ** 40, logVersion: 1, logOffset: 0, baseFile: 'f-0_0-0-0_0.parquet', logFiles: ['.f-0_1.log.1_0-0-0'],
  cdcStats: new Map([['p=1/x.cdc', 17]]),
};

describe('timeline files', () => {
  test('commit details come back as they were written', () => {
    const details = {
      stats: new Map([['p=1', [stat]]]), replaced: new Map([['p=2', ['g-0', 'h-0']]]), extra: new Map([['schema', '{}'], ['é', 'ü']]),
      operation: 'CLUSTER', compacted: true,
    };
    const found = parseCommitMetadata(decodeInstantFile(encodeCommit('replacecommit', details)));
    const [{ prevCommit, ...written }] = found.stats.get('p=1');
    assert.equal(prevCommit, 'null');
    for (const [name, value] of Object.entries(stat)) {assert.deepEqual(written[name], value, name);}
    assert.deepEqual({ ...found, stats: undefined }, { ...details, stats: undefined });
  });

  test('an instant goes from requested to completed', async () => {
    const storage = new MemoryStorage();
    const writer = new TimelineWriter(storage, config);
    const states = async () => (await loadTimeline(storage, config)).instants.map(({ time, action, state }) => `${time} ${action} ${state}`);
    await writer.request('20260101000000000', 'commit');
    assert.deepEqual(await states(), ['20260101000000000 commit requested']);
    await writer.start('20260101000000000', 'commit', encodeCommit('commit', { ...noCommitDetails, operation: 'UPSERT' }));
    assert.deepEqual(await states(), ['20260101000000000 commit inflight']);
    await writer.complete('20260101000000000', 'commit', '20260101000000001', encodeCommit('commit', { ...noCommitDetails, stats: new Map([['', []]]) }));
    const timeline = await loadTimeline(storage, config);
    assert.equal(timeline.completionTime('20260101000000000'), '20260101000000001');
    assert.deepEqual([...(await commitMetadata(timeline, timeline.commits[0])).stats], [['', []]]);
    assert.deepEqual(storage.keys().sort(), [
      '.hoodie/timeline/20260101000000000.commit.requested', '.hoodie/timeline/20260101000000000.inflight',
      '.hoodie/timeline/20260101000000000_20260101000000001.commit',
    ]);
  });

  test('two writers cannot create the same instant', async () => {
    const writer = new TimelineWriter(new MemoryStorage(), config);
    await writer.request('1', 'deltacommit');
    await assert.rejects(writer.request('1', 'deltacommit'), HudiCommitConflictError);
  });

  test('a pending instant can be taken back', async () => {
    const storage = new MemoryStorage();
    const writer = new TimelineWriter(storage, config);
    await writer.request('1', 'commit');
    await writer.start('1', 'commit');
    await writer.remove('1', 'commit');
    await writer.remove('1', 'commit');
    assert.deepEqual(storage.keys(), []);
  });

  test('service plans keep their maps and lists', () => {
    const plan = {
      version: 2, extraMetadata: new Map([['engine', 'x']]), preserveHoodieMetadata: false, missingSchedulePartitions: [],
      operations: [{
        baseInstantTime: '1', deltaFilePaths: ['.a.log.1_0-0-0'], dataFilePath: null, fileId: 'a', partitionPath: '',
        metrics: new Map([['TOTAL_LOG_FILES', 1]]),
      }],
    };
    const found = decodeInstantFile(encodeInstantFile('compactionPlan', plan));
    assert.equal(found.version, 2);
    assert.deepEqual(found.operations[0].deltaFilePaths, ['.a.log.1_0-0-0']);
    assert.equal(found.operations[0].dataFilePath, null);
  });
});
