import { HudiError, invalid } from './errors.js';
import { keyGenerator } from './key-generator.js';
import { rowReader } from './row-values.js';
import { fieldOf } from './schema.js';
import type { HudiStruct } from './schema.js';
import type { Settings } from './settings.js';
import { isRecord } from './text.js';

/** @internal The folders of partitions, which are given as folder names or as objects with the partition columns. */
export function partitionFolders({ config, get }: Settings, schema: HudiStruct, wanted: Iterable<string | object>): Set<string> {
  if (config.partitionSpec.length === 0) {throw new HudiError('INVALID_OPERATION', 'The table has no partitions');}
  const names = [...new Set(config.partitionSpec.map(({ name }) => fieldOf(schema, name) ? name : name.split('.')[0] as string))];
  const fields = names.flatMap((name) => fieldOf(schema, name) ?? []);
  const read = rowReader(fields);
  const generator = keyGenerator(config, schema.fields, get);
  return new Set(Array.from(typeof wanted === 'string' ? [wanted] : wanted, (item) => {
    if (typeof item === 'string') {return item.replace(/^\/+|\/+$/gu, '');}
    if (!isRecord(item) || names.some((name) => !(name in item))) {throw invalid(`A partition is a folder name, or an object with ${names.join(', ')}`);}
    const values = read(item);
    return generator.partition(schema.fields.map((field) => [values[fields.indexOf(field)] ?? null]), 0);
  }));
}
