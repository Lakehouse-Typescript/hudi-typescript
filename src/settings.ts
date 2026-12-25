import { invalid } from './errors.js';
import type { TableConfig } from './table-config.js';

/** Settings of Hudi by their own names, such as `hoodie.parquet.max.file.size`. */
export interface HudiSettings {
  readonly [key: `hoodie.${string}`]: string | number | boolean | undefined;
  /** The time zone in which the functions of expression indexes see timestamps. Defaults to that of the process. */
  readonly 'spark.sql.session.timeZone'?: string | undefined;
}

/** @internal Picks the `hoodie.*` entries out of an options object. */
export function takeSettings(options: object): Map<string, string> {
  const settings = new Map<string, string>();
  for (const [key, value] of Object.entries(options) as [string, unknown][]) {
    if (!key.startsWith('hoodie.') && key !== 'spark.sql.session.timeZone' || value === undefined) {continue;}
    if (typeof value !== 'string' && typeof value !== 'number' && typeof value !== 'boolean') {
      throw invalid(`${key} takes text, a number or a boolean`);
    }
    settings.set(key, String(value));
  }
  return settings;
}

const tableSettings = /^hoodie\.(?:table\.(?!services\.)|timeline\.(?:path|layout)|populate\.meta\.fields$|record\.merge\.|datasource\.write\.(?:hive_style_partitioning|partitionpath\.urlencode|drop\.partition\.columns)$)/u;

/** @internal What a writer goes by: its own settings, then those of the table, then Hudi's defaults. */
export class Settings {
  constructor(readonly config: TableConfig, private readonly own: ReadonlyMap<string, string> = new Map()) {
    for (const [key, value] of own) {
      const stored = config.get(key);
      if (tableSettings.test(key) && stored !== undefined && stored !== value) {
        throw invalid(`${key} is ${JSON.stringify(stored)} for this table and cannot be ${JSON.stringify(value)} for one writer`);
      }
    }
  }

  with(more: ReadonlyMap<string, string>): Settings {
    return more.size === 0 ? this : new Settings(this.config, new Map([...this.own, ...more]));
  }

  /** The settings that came from the caller. */
  get given(): ReadonlyMap<string, string> {return this.own;}

  readonly get = (key: string): string | undefined => this.own.get(key) ?? this.config.get(key);

  flag(key: string, fallback: boolean): boolean {
    const value = this.get(key)?.trim().toLowerCase();
    if (value === undefined || value === '') {return fallback;}
    if (value !== 'true' && value !== 'false') {throw invalid(`${key} takes true or false, not ${JSON.stringify(value)}`);}
    return value === 'true';
  }

  number(key: string, fallback: number, least = 0): number {
    const text = this.get(key)?.trim();
    if (text === undefined || text === '') {return fallback;}
    const value = Number(text);
    if (!Number.isFinite(value) || value < least) {throw invalid(`${key} takes a number of at least ${least}, not ${JSON.stringify(text)}`);}
    return value;
  }
}
