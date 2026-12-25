import { corrupt, UnsupportedHudiFeatureError } from './errors.js';
import { MetadataPartition } from './metadata-table.js';
import type { MetadataTable } from './metadata-table.js';
import { readIfExists } from './storage.js';
import type { HudiStorage, WritableStorage } from './storage.js';
import type { TableConfig } from './table-config.js';
import { encodeUtf8, isRecord, parseJson } from './text.js';

/** @internal */
export const INDEX_DEFINITIONS_KEY = 'hoodie.table.index.defs.path';
/** @internal */
export const INDEX_DEFINITIONS_FILE = '.hoodie/.index_defs/index.json';

/** @internal What an index of the metadata table is made from. */
export interface IndexDefinition {
  /** The partition of the metadata table that holds it. */
  readonly name: string;
  readonly type: string;
  readonly function: string;
  readonly sourceFields: readonly string[];
  readonly options: Readonly<Record<string, string>>;
  readonly version?: string | undefined;
}

/** @internal The column that a secondary or expression index is on. */
export function indexedColumn({ name, sourceFields: [column, ...others] }: IndexDefinition): string {
  if (column === undefined || others.length > 0) {throw new UnsupportedHudiFeatureError(`The index ${name} is on ${column === undefined ? 'no column' : 'several columns'}`);}
  return column;
}

/** Hudi 1.0 left out the version, which was the first one then. */
function parseDefinition(name: string, value: unknown, tableVersion: number): IndexDefinition {
  if (!isRecord(value)) {throw corrupt(`The definition of the index ${name} is invalid`);}
  const { indexType, indexFunction, sourceFields, indexOptions, version } = value;
  return {
    name, type: String(indexType ?? ''), function: String(indexFunction ?? ''),
    sourceFields: Array.isArray(sourceFields) ? sourceFields.map(String) : [],
    options: isRecord(indexOptions) ? Object.fromEntries(Object.entries(indexOptions).map(([key, item]) => [key, String(item)])) : {},
    ...(typeof version === 'string' ? { version } : tableVersion < 9 && { version: 'V1' }),
  };
}

/** @internal The indexes of a table, as `index.json` lists them. */
export class IndexDefinitions {
  constructor(private readonly definitions: ReadonlyMap<string, IndexDefinition> = new Map()) {}

  static async load(storage: HudiStorage, config: TableConfig, signal?: AbortSignal): Promise<IndexDefinitions> {
    const bytes = await readIfExists(storage, definitionsPath(config), signal);
    if (!bytes || bytes.length === 0) {return new IndexDefinitions();}
    const root = parseJson(bytes);
    const entries = isRecord(root) && isRecord(root.indexDefinitions) ? Object.entries(root.indexDefinitions) : [];
    return new IndexDefinitions(new Map(entries.map(([name, value]) => [name, parseDefinition(name, value, config.version)])));
  }

  get(name: string): IndexDefinition | undefined {return this.definitions.get(name);}

  require(name: string): IndexDefinition {
    const definition = this.get(name);
    if (!definition) {throw corrupt(`The table has the index ${name}, but not what it is made from`);}
    return definition;
  }

  get names(): string[] {return [...this.definitions.keys()];}

  /** Whether an index is made from the same things in both. */
  same(other: IndexDefinitions, name: string): boolean {return JSON.stringify(this.get(name)) === JSON.stringify(other.get(name));}

  with(definition: IndexDefinition): IndexDefinitions {
    return new IndexDefinitions(new Map([...this.definitions, [definition.name, definition]]));
  }

  without(name: string): IndexDefinitions {
    return new IndexDefinitions(new Map([...this.definitions].filter(([key]) => key !== name)));
  }

  async save(storage: WritableStorage, config: TableConfig): Promise<void> {
    const indexDefinitions = Object.fromEntries([...this.definitions].map(([key, { name, type, function: own, sourceFields, options, version }]) =>
      [key, { indexName: name, indexType: type, indexFunction: own, sourceFields, indexOptions: options, ...(version !== undefined && { version }) }]));
    await storage.replace(definitionsPath(config), encodeUtf8(JSON.stringify({ indexDefinitions }, undefined, 2)));
  }
}

function definitionsPath(config: TableConfig): string {
  const path = config.get(INDEX_DEFINITIONS_KEY)?.trim() || INDEX_DEFINITIONS_FILE;
  const start = path.indexOf('.hoodie/');
  // Older writers stored the full address.
  return start > 0 ? path.slice(start) : path;
}

/** @internal Whether a record index has file groups for each partition, which tells keys apart only within one. */
export async function splitsRecordIndex(definitions: IndexDefinitions, metadata: MetadataTable): Promise<boolean> {
  return definitions.get(MetadataPartition.recordIndex)?.options.isPartitioned === 'true' || metadata.indexesRecordsByPartition();
}
