import { formatProperties } from './properties.js';
import { joinKey } from './storage.js';
import type { WritableStorage } from './storage.js';

/** @internal Marks folders that hold data files. */
export const PARTITION_FILE = '.hoodie_partition_metadata';

/** @internal Marks a folder as a partition, unless it is one already. */
export async function markPartition(storage: WritableStorage, partition: string, instant: string, signal?: AbortSignal): Promise<void> {
  const key = joinKey(partition, PARTITION_FILE);
  if (await storage.stat(key, signal)) {return;}
  const depth = partition === '' ? 0 : partition.split('/').length;
  await storage.create(key, formatProperties(new Map([['commitTime', instant], ['partitionDepth', String(depth)]]), 'partition metadata'), signal);
}
