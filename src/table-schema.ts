import { openBaseFile } from './base-file.js';
import { commitMetadata } from './commit-metadata.js';
import { parseDataFile } from './file-names.js';
import { blockSchema, cachedSchema, readLogBlocks } from './log-format.js';
import { storageSource } from './parquet-read.js';
import { fieldOf, withoutMetaFields } from './schema.js';
import type { HudiStruct } from './schema.js';
import type { Timeline } from './timeline.js';

/** The commit metadata entry that holds the table's schema. */
export const SCHEMA_KEY = 'schema';

/** @internal The table's schema at an instant, without meta columns. Undefined for a table that has none yet. */
export async function tableSchema(timeline: Timeline, until: string | undefined, signal?: AbortSignal): Promise<HudiStruct | undefined> {
  const { config } = timeline;
  let schema: HudiStruct | undefined;
  for await (const commit of timeline.commitsBack(until)) {
    const text = (await commitMetadata(timeline, commit, signal)).extra.get(SCHEMA_KEY);
    if (text) {schema = withoutMetaFields(cachedSchema(text)); break;}
  }
  schema ??= config.createSchema;
  if (!schema) {
    const stored = await schemaFromFiles(timeline, until, signal);
    schema = stored && withoutMetaFields(stored);
  }
  if (!schema || !config.dropsPartitionColumns) {return schema;}
  const missing = config.partitionFields.filter((name) => !fieldOf(schema as HudiStruct, name));
  return missing.length === 0 ? schema
    : { ...schema, fields: [...schema.fields, ...missing.map((name) => ({ name, type: 'string' as const, nullable: true, default: null }))] };
}

/** @internal The schema that the last commit with rows wrote its files with, meta columns included. */
export async function schemaFromFiles(timeline: Timeline, until: string | undefined, signal?: AbortSignal): Promise<HudiStruct | undefined> {
  const { storage } = timeline;
  for (const commit of timeline.commits.filter(({ time }) => until === undefined || time <= until).reverse()) {
    const { stats } = await commitMetadata(timeline, commit, signal);
    for (const { path, partitionPath, numInserts, numUpdateWrites } of [...stats.values()].flat()) {
      if (numInserts <= 0 && numUpdateWrites <= 0) {continue;}
      const file = parseDataFile(partitionPath, path.slice(path.lastIndexOf('/') + 1), 0);
      const stat = file && await storage.stat(file.path, signal);
      if (!stat) {continue;}
      if (file.kind === 'base') {
        const stored = await openBaseFile(timeline, { ...file, size: stat.size }, { signal });
        const text = stored.property('parquet.avro.schema');
        return text ? cachedSchema(text) : stored.schema;
      }
      let schema: HudiStruct | undefined;
      for await (const block of readLogBlocks(storageSource(storage, file.path, stat.size, signal))) {
        if (block.kind === 'avro' || block.kind === 'parquet') {schema = blockSchema(block);}
      }
      if (schema) {return schema;}
    }
  }
  return undefined;
}
