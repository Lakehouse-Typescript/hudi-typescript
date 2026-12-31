// Isolate page planning on one open timeline. No Parquet or row decoding is timed.
import assert from 'node:assert/strict';
import { changePage } from '../dist/change-page.js';
import { MemoryStorage } from '../dist/memory-storage.js';
import { TableConfig } from '../dist/table-config.js';
import { Timeline } from '../dist/timeline.js';

const config = new TableConfig(new Map([['hoodie.table.version', '9'], ['hoodie.table.name', 'trips']]));
const count = 10_000, maxCommits = 100;
const commits = Array.from({ length: count }, (_, n) => ({
  time: String(20260101000000000n + BigInt(n)), action: 'commit', state: 'completed', fileName: '',
}));

async function measure(archived) {
  const history = commits.slice(0, archived);
  const timeline = new Timeline(new MemoryStorage(), config, commits.slice(archived), async () => history);
  const snapshot = { config, timeline, until: commits.at(-1).time };
  const times = [];
  for (let round = -2; round < 7; round++) {
    let after, index = 0;
    const start = performance.now();
    do {
      const page = await changePage(snapshot, { after, maxCommits });
      assert.equal(page.commits.length, Math.min(maxCommits, count - index));
      for (const commit of page.commits) {assert.equal(commit.instant, commits[index++].time);}
      assert.equal(page.hasMore, index < count);
      after = page.cursor;
    } while (index < count);
    if (round >= 0) {times.push(performance.now() - start);}
  }
  console.log(`${archived} archived, median ${times.sort((a, b) => a - b)[3].toFixed(2)} ms`);
}

console.log(`${process.version}, ${count} commits, ${maxCommits} per page, median of 7 passes`);
await measure(0);
await measure(count - 30);
