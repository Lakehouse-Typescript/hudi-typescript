import { changedSummary, unknownSummary } from './column-range.js';
import { droppedStats, fromColumnStats, joinSummaries, toColumnStats } from './column-stats.js';
import type { StatsVersion } from './column-stats.js';
import type { MovedColumn } from './draft.js';
import { filesOf } from './file-view.js';
import { columnStatsKey, MetadataKind, partitionName, partitionStatsKey } from './metadata-record.js';
import type { ColumnStats, MetadataRecord } from './metadata-record.js';
import { MetadataPartition } from './metadata-table.js';
import type { MetadataTable } from './metadata-table.js';
import type { IndexChanges } from './metadata-write.js';
import type { ColumnSummary } from './parquet-write.js';
import { RECORD_KEY_FIELD } from './schema.js';
import type { Snapshot } from './snapshot.js';

/** What a file has in a column. `none` is for files without rows. */
type Known = ColumnSummary | 'none' | undefined;

/**
 * @internal What the statistics of the table's files say about columns that get another name or type. Readers look for them by the new
 * name, and some leave out whole partitions that have none.
 */
export async function movedStatistics(now: Snapshot, metadata: MetadataTable, moved: readonly MovedColumn[], version: StatsVersion, signal: AbortSignal | undefined): Promise<IndexChanges[]> {
  if (moved.length === 0) {return [];}
  const files = (await now.slices({ signal })).flatMap(filesOf);
  const { metaFields } = now.config;
  const [stats, stale] = await Promise.all([
    now.statistics(metadata, files, [...new Set([...moved.flatMap(({ source }) => source?.name ?? []), ...metaFields ? [RECORD_KEY_FIELD] : []])]),
    metadata.columnStats(files, moved.map(({ field }) => field.name)),
  ]);
  const [columns, partitions] = [new Map<string, MetadataRecord>(), new Map<string, MetadataRecord>()];
  for (const move of moved) {
    const { field } = move;
    const totals = new Map<string, ColumnSummary | undefined>();
    for (const file of files) {
      const path = `${file.partition}/${file.name}`;
      const [own, former] = [stats.get(path), stale.get(path)?.get(field.name)];
      const summary = move.source ? movedSummary(move, own, metaFields) : formerSummary(move, former);
      if (summary === 'none') {continue;}
      const put = (value: ColumnStats): void => {columns.set(columnStatsKey(file.partition, file.name, field.name), { kind: MetadataKind.columnStats, stats: value });};
      // Hudi puts the bounds of a file together with those from before, unless they are tight.
      if (summary) {put(toColumnStats(file.name, field, summary, version, true));} else if (former) {put(droppedStats(file.name, field.name));}
      const total = totals.get(file.partition);
      totals.set(file.partition, totals.has(file.partition) ? total && summary && joinSummaries(field, total, summary) : summary);
    }
    for (const [partition, total] of totals) {
      const name = partitionName(partition);
      partitions.set(partitionStatsKey(partition, field.name), {
        kind: MetadataKind.partitionStats, stats: total ? toColumnStats(name, field, total, version, true) : droppedStats(name, field.name),
      });
    }
  }
  return [
    { partition: MetadataPartition.columnStats, records: columns },
    ...metadata.has(MetadataPartition.partitionStats) ? [{ partition: MetadataPartition.partitionStats, records: partitions }] : [],
  ];
}

function movedSummary({ field, source }: MovedColumn, own: ReadonlyMap<string, ColumnStats> | undefined, metaFields: boolean): Known {
  if (!source) {return undefined;}
  const stored = own?.get(source.name);
  const summary = stored && fromColumnStats(source, stored);
  if (summary) {return changedSummary(summary, source.type, field.type);}
  // Every file with rows has statistics of the record key.
  return !stored && metaFields && !own?.has(RECORD_KEY_FIELD) ? 'none' : unknownSummary(field.type);
}

/** A new column is null in all files there are. The bounds of the one that had its name stay, as readers of older snapshots need them. */
function formerSummary({ field }: MovedColumn, former: ColumnStats | undefined): Known {
  if (!former) {return 'none';}
  const summary = fromColumnStats(field, former);
  return summary && { ...summary, values: summary.values + 1, nulls: summary.nulls + 1 };
}
