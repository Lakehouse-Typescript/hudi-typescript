// Compares the metadata table with the files and the rows that are there. This looks inside the package, so it imports modules of dist.
import { statsRange } from '../dist/column-range.js';
import { listDataFiles, listPartitions } from '../dist/file-view.js';
import { MetadataTable } from '../dist/metadata-table.js';
import { FileStorage, openTable } from '../dist/index.js';
import { readTableConfig } from '../dist/table-config.js';
import { loadTimeline } from '../dist/timeline.js';

async function open(location) {
  const storage = typeof location === 'string' ? new FileStorage(location) : location;
  const timeline = await loadTimeline(storage, await readTableConfig(storage));
  return { storage, timeline, metadata: await MetadataTable.open(timeline) };
}

/** hudi-rs does not see commits of the metadata table that began before its last compaction and ended after it. */
export async function hidesCommits(location) {
  const { metadata } = await open(location);
  const commits = metadata?.timeline.commits ?? [];
  const compaction = commits.findLast(({ action }) => action === 'commit');
  return compaction !== undefined && commits.some(({ time, completionTime }) => time < compaction.time && completionTime > compaction.time);
}

/** Texts that say what is wrong. */
export async function checkMetadata(location) {
  const { storage, timeline, metadata } = await open(location);
  if (!metadata) {return [];}
  const wrong = [];
  // Files of a commit that failed stay until somebody rolls it back.
  const pending = new Set(timeline.instants.filter(({ state, action }) => state !== 'completed' && action !== 'savepoint').map(({ time }) => time));
  const partitions = await listPartitions(storage);
  const there = (await Promise.all(partitions.map((partition) => listDataFiles(storage, partition)))).flat().filter(({ instant }) => !pending.has(instant));
  const listed = await metadata.files(await metadata.partitionPaths());
  const names = (files) => new Set(files.map(({ partition, name, size }) => `${partition}/${name} ${size}`));
  const [real, known] = [names(there), names(listed)];
  wrong.push(...[...real].filter((name) => !known.has(name)).map((name) => `${name} is not in the listing`));
  wrong.push(...[...known].filter((name) => !real.has(name)).map((name) => `${name} is listed and not there`));

  const table = await openTable(location);
  const fields = table.schema.fields.filter(({ type }) => typeof type === 'string');
  const columns = ['_hoodie_record_key', '_hoodie_partition_path', '_hoodie_file_name'];
  const rows = await table.read({ columns: [...columns, ...fields.map(({ name }) => name)] });
  const fileId = (row) => row._hoodie_file_name.split('_')[0];
  if (metadata.has('record_index') && !await metadata.indexesRecordsByPartition()) {
    const locations = await metadata.recordLocations(rows.map((row) => row._hoodie_record_key));
    for (const row of rows) {
      const found = locations.get(row._hoodie_record_key);
      if (found?.fileId !== fileId(row) || found.partition !== row._hoodie_partition_path) {wrong.push(`the record index has ${row._hoodie_record_key} in ${found?.partition}/${found?.fileId}`);}
    }
    const { size } = await metadata.scan('record_index');
    if (size !== rows.length) {wrong.push(`the record index has ${size} keys for ${rows.length} rows`);}
  }
  if (metadata.has('column_stats')) {
    // Rows of files with logs may be in any of them, so this looks at base files without logs.
    const alone = there.filter((file) => 'extension' in file && !there.some((other) => other !== file && other.fileId === file.fileId));
    const stats = await metadata.columnStats(alone, fields.map(({ name }) => name));
    for (const row of rows) {
      const own = stats.get(`${row._hoodie_partition_path}/${row._hoodie_file_name}`);
      for (const { name, type } of own ? fields : []) {
        const range = own.get(name) && statsRange(own.get(name), type);
        const value = row[name];
        if (range && (value === null ? !range.nulls : typeof value !== 'string' && (value < range.min || value > range.max))) {
          wrong.push(`the statistics of ${name} in ${row._hoodie_file_name} are ${range.min} to ${range.max}, without ${value}`);
        }
      }
    }
  }
  return wrong.slice(0, 5);
}
