import { changePage } from './change-page.js';
import type { ChangePage, ChangePageOptions } from './change-page.js';
import { readChanges } from './changes.js';
import type { ChangeOptions, RowChange } from './changes.js';
import { HudiError, invalid } from './errors.js';
import { readHistory } from './history.js';
import type { HistoryOptions, HudiCommit } from './history.js';
import { IndexDefinitions } from './index-definitions.js';
import { indexedGroups } from './index-lookup.js';
import type { LookupSource } from './index-lookup.js';
import { readByKey, readByKeys } from './key-read.js';
import { toInstantTime } from './instant.js';
import { captureReadOptions } from './read-options.js';
import type { ColumnarBatch, ColumnarScanOptions, KeyReadOptions, ReadColumnName, ReadOptions, SelectedRow, TimeInput } from './read-options.js';
import { isOutdated } from './outdated.js';
import type { RowKey } from './row-keys.js';
import { rowBuilder, valueReader } from './row-values.js';
import { planScan, scanBatches, selectColumns } from './scan.js';
import type { RowMerge, Scan } from './scan.js';
import type { Row } from './schema-builder.js';
import type { HudiField, HudiStruct } from './schema.js';
import { Settings } from './settings.js';
import type { Batch } from './slice-reader.js';
import { Snapshot } from './snapshot.js';
import type { HudiTableType, TableConfig } from './table-config.js';
import { same } from './values.js';
import type { Convert } from './values.js';
import type { WriterOptions } from './write-context.js';

const defaultBatch = 1 << 16;

/** @internal What a table object is made of. */
export interface TableState extends WriterOptions {
  readonly snapshot: Snapshot;
  readonly merge: RowMerge | undefined;
}

/** One current base file of a Copy-on-Write snapshot. Paths are relative to the table. */
export interface HudiBaseFile {
  readonly path: string;
  readonly partition: string;
  readonly fileId: string;
  readonly instant: string;
  readonly size: number;
}

type Names<RowType extends object> = readonly ReadColumnName<RowType>[];

interface ColumnarFormat<Result> {
  readonly readers: readonly Convert[];
  build(vectors: readonly ArrayLike<unknown>[], rowCount: number): Result;
}

/** A table at one point of its timeline. It keeps returning the same rows while others write to the table. */
export class HudiTableReader<RowType extends object = Row> {
  /** @internal */
  constructor(/** @internal */ protected readonly _state: TableState) {}

  /** @internal */
  protected get _config(): TableConfig {return this._state.snapshot.config;}

  get location(): string {return this._state.snapshot.storage.location;}

  get name(): string {return this._config.name;}

  get type(): HudiTableType {return this._config.type;}

  /** The version of the table format. */
  get tableVersion(): number {return this._config.version;}

  get schema(): HudiStruct {return this._state.snapshot.schema;}

  /** The last commit that this object sees. Undefined for a table without commits. */
  get instant(): string | undefined {return this._state.snapshot.instant;}

  get recordKey(): readonly string[] {return this._config.recordKeyFields;}

  get partitionBy(): readonly string[] {return this._config.partitionFields;}

  get orderingFields(): readonly string[] {return this._config.orderingFields;}

  /** The settings in `hoodie.properties`. */
  get properties(): Readonly<Record<string, string>> {return Object.fromEntries(this._config.properties);}

  /** Lists the live base files of this Copy-on-Write snapshot without decoding rows. */
  async planBaseFiles({ signal }: { readonly signal?: AbortSignal | undefined } = {}): Promise<HudiBaseFile[]> {
    signal?.throwIfAborted();
    if (this.type !== 'copy-on-write') {
      throw new HudiError('UNSUPPORTED_FEATURE', 'Use scan() to include Merge-on-Read log records');
    }
    const slices = await this.present(signal, this._state.snapshot.slices({ signal }));
    signal?.throwIfAborted();
    return slices.map(({ base, logs }) => {
      if (!base || logs.some((log) => !log.cdc)) {
        throw new HudiError('UNSUPPORTED_FEATURE', 'This snapshot needs log records as well as base files');
      }
      const { path, partition, fileId, instant, size } = base;
      return { path, partition, fileId, instant, size };
    }).sort((a, b) => a.path < b.path ? -1 : a.path > b.path ? 1 : 0);
  }

  /**
   * The row with this key. The key is the value of the key column, or an object with all key columns. Where each partition has keys of
   * its own, the object can have the partition columns too.
   */
  async get<const Columns extends Names<RowType> = Names<RowType>>(
    key: RowKey, { columns, signal }: KeyReadOptions<RowType, Columns> = {},
  ): Promise<SelectedRow<RowType, Columns> | undefined> {
    return await this.present(signal, readByKey(this.source(signal), key, columns)) as SelectedRow<RowType, Columns> | undefined;
  }

  /** The rows with these keys, in the order of the keys. Keys without a row are left out. */
  async getAll<const Columns extends Names<RowType> = Names<RowType>>(
    keys: Iterable<RowKey>, { columns, signal }: KeyReadOptions<RowType, Columns> = {},
  ): Promise<SelectedRow<RowType, Columns>[]> {
    if (typeof keys === 'string' || typeof keys?.[Symbol.iterator] !== 'function') {throw invalid('getAll takes a list of keys');}
    return await this.present(signal, readByKeys(this.source(signal), keys, columns)) as SelectedRow<RowType, Columns>[];
  }

  /** All matching rows at once. */
  async read<const Columns extends Names<RowType> = Names<RowType>>(options: ReadOptions<RowType, Columns> = {}): Promise<SelectedRow<RowType, Columns>[]> {
    const rows: SelectedRow<RowType, Columns>[] = [];
    for await (const { batch, build } of this.batches(options as ReadOptions)) {
      for (let row = 0; row < batch.rows; row++) {rows.push(build(batch.columns, row) as SelectedRow<RowType, Columns>);}
    }
    return rows;
  }

  /** Matching rows one by one, without holding all of them in memory. */
  async* scan<const Columns extends Names<RowType> = Names<RowType>>(
    options: ReadOptions<RowType, Columns> = {},
  ): AsyncGenerator<SelectedRow<RowType, Columns>, void, undefined> {
    for await (const { batch, build, signal } of this.batches(options as ReadOptions)) {
      signal?.throwIfAborted();
      for (let row = 0; row < batch.rows; row++) {
        yield build(batch.columns, row) as SelectedRow<RowType, Columns>;
        signal?.throwIfAborted();
      }
    }
  }

  private source(signal: AbortSignal | undefined): LookupSource {
    const { snapshot, merge, given } = this._state;
    const { config, storage } = snapshot;
    let definitions: Promise<IndexDefinitions> | undefined;
    return { snapshot, merge, signal, settings: new Settings(config, given), definitions: () => definitions ??= IndexDefinitions.load(storage, config, signal) };
  }

  private plan(input: ReadOptions): Promise<Scan> {
    const options = captureReadOptions(input);
    const source = this.source(options.signal);
    return this.present(options.signal, planScan({ ...source, ...(this._state.uniqueKeys && { lookup: (condition, keys) => indexedGroups(source, condition, keys) }) }, options));
  }

  /** Cleaning may take files away that this object still sees. */
  private async present<Result>(signal: AbortSignal | undefined, result: Promise<Result>): Promise<Result> {
    try {return await result;} catch (error) {
      const { snapshot } = this._state;
      if (!await isOutdated(error, snapshot, signal).catch(() => false)) {throw error;}
      throw new HudiError('SNAPSHOT_UNAVAILABLE', `Cleaning has removed files that the table had at ${snapshot.instant}. Read its newest state with latest()`, { cause: error });
    }
  }

  private async* run(scan: Scan): AsyncGenerator<Batch, void, undefined> {
    const { signal } = scan.options;
    const batches = scanBatches(scan);
    try {
      for (let result = await this.present(signal, batches.next()); !result.done; result = await this.present(signal, batches.next())) {yield result.value;}
    } finally {await batches.return();}
  }

  private async* batches(options: ReadOptions) {
    const scan = await this.plan(options);
    const build = rowBuilder(scan.columns);
    for await (const batch of this.run(scan)) {yield { batch, build, signal: scan.options.signal };}
  }

  /** Matching rows in batches of one array per column. */
  scanColumnar<const Columns extends Names<RowType> = Names<RowType>>(
    options: ColumnarScanOptions<RowType, Columns> = {},
  ): AsyncGenerator<ColumnarBatch<SelectedRow<RowType, Columns>>, void, undefined> {
    return this._scanColumnar(options as ColumnarScanOptions, (fields) => ({
      readers: fields.map(({ type }) => valueReader(type)),
      build: (vectors, rows) => columnar<SelectedRow<RowType, Columns>>(fields, vectors, rows),
    }));
  }

  /** @internal The projection of this snapshot, including requested Hudi metadata. */
  _selectColumns(names: readonly string[] | undefined): readonly HudiField[] {
    return selectColumns(this._state.snapshot, names);
  }

  /** @internal A format can consume native values, such as unscaled decimals, before conversion to row values. */
  async* _scanColumnar<Result>(
    options: ColumnarScanOptions, format: (fields: readonly HudiField[]) => ColumnarFormat<Result>,
  ): AsyncGenerator<Result, void, undefined> {
    const { batchSize = defaultBatch } = options;
    if (!Number.isSafeInteger(batchSize) || batchSize < 1) {throw invalid('batchSize must be a whole number above 0');}
    const scan = await this.plan(options);
    const { signal } = scan.options;
    signal?.throwIfAborted();
    const { readers, build } = format(scan.columns);
    for await (const { rows, columns } of this.run(scan)) {
      signal?.throwIfAborted();
      for (let start = 0; start < rows; start += batchSize) {
        const end = Math.min(rows, start + batchSize);
        const vectors = scan.columns.map((_, slot) => slice(columns[slot] as ArrayLike<unknown>, start, end, readers[slot] as Convert));
        yield build(vectors, end - start);
        signal?.throwIfAborted();
      }
    }
  }

  /** All matching rows as one array per column. */
  async readColumnar<const Columns extends Names<RowType> = Names<RowType>>(
    options: ReadOptions<RowType, Columns> = {},
  ): Promise<ColumnarBatch<SelectedRow<RowType, Columns>>> {
    const scan = await this.plan(options as ReadOptions);
    const readers = scan.columns.map(({ type }) => valueReader(type));
    const parts: ArrayLike<unknown>[][] = scan.columns.map(() => []);
    let rowCount = 0;
    for await (const { rows, columns } of this.run(scan)) {
      rowCount += rows;
      for (const [slot, list] of parts.entries()) {list.push(slice(columns[slot] as ArrayLike<unknown>, 0, rows, readers[slot] as Convert));}
    }
    return columnar(scan.columns, parts.map((list) => join(list, rowCount)), rowCount);
  }

  /** What happened to the table up to this object's instant, newest first. */
  history(options?: HistoryOptions): Promise<HudiCommit[]> {
    const { timeline, until } = this._state.snapshot;
    return readHistory(timeline, until, options);
  }

  /**
   * What commits did to the rows: each insert, update and delete, with the row before and after. Within a commit, deletes
   * come first, so that applying the changes in turn gives the table's rows.
   */
  changes<const Columns extends Names<RowType> = Names<RowType>>(
    options: ChangeOptions<RowType, Columns> = {},
  ): AsyncGenerator<RowChange<SelectedRow<RowType, Columns>>, void, undefined> {
    const { snapshot, merge } = this._state;
    return readChanges(snapshot, options as ChangeOptions, merge) as AsyncGenerator<RowChange<SelectedRow<RowType, Columns>>, void, undefined>;
  }

  /** Read a page of whole commits. Continue with its cursor after applying all its changes. */
  changePage<const Columns extends Names<RowType> = Names<RowType>>(
    options: ChangePageOptions<RowType, Columns> = {},
  ): Promise<ChangePage<SelectedRow<RowType, Columns>>> {
    const { snapshot, merge } = this._state;
    return changePage(snapshot, options as ChangePageOptions, merge) as Promise<ChangePage<SelectedRow<RowType, Columns>>>;
  }

  /** @internal */
  protected async _latestState(signal?: AbortSignal): Promise<TableState> {
    const { snapshot } = this._state;
    return { ...this._state, snapshot: await Snapshot.load(snapshot.storage, { metadata: snapshot.usesMetadata, signal }) };
  }

  /** @internal The state of the same table at an earlier time. */
  protected async _stateAt(time: TimeInput, signal?: AbortSignal): Promise<TableState> {
    return { ...this._state, snapshot: await this._state.snapshot.before(toInstantTime(time, this._config.zone), signal) };
  }
}

function columnar<RowType extends object>(fields: readonly HudiField[], vectors: readonly ArrayLike<unknown>[], rowCount: number): ColumnarBatch<RowType> {
  const columns = Object.fromEntries(fields.map(({ name }, slot) => [name, vectors[slot]]));
  return { columns: columns as unknown as ColumnarBatch<RowType>['columns'], rowCount };
}

interface Sliceable extends ArrayLike<unknown> {
  slice(start: number, end: number): ArrayLike<unknown>;
}

const isTyped = (vector: ArrayLike<unknown>): vector is ArrayLike<unknown> & Sliceable => ArrayBuffer.isView(vector);

/** Rows of a column in the form that users see. A new array, unless all of a typed array is asked for. */
function slice(vector: ArrayLike<unknown>, start: number, end: number, read: Convert): ArrayLike<unknown> {
  if (read === same && (isTyped(vector) || Array.isArray(vector))) {
    return start === 0 && end === vector.length ? vector : (vector as Sliceable).slice(start, end);
  }
  const result: unknown[] = Array(end - start);
  for (let row = start; row < end; row++) {
    const value = vector[row];
    result[row - start] = value === null || value === undefined ? null : read(value);
  }
  return result;
}

interface Joinable extends ArrayLike<unknown> {
  set(values: ArrayLike<unknown>, offset: number): void;
}

function join(parts: readonly ArrayLike<unknown>[], length: number): ArrayLike<unknown> {
  const [first] = parts;
  if (parts.length <= 1 || !first) {return first ?? [];}
  if (isTyped(first) && parts.every((part) => part.constructor === first.constructor)) {
    const result = new (first.constructor as new (size: number) => Joinable)(length);
    let offset = 0;
    for (const part of parts) {result.set(part, offset); offset += part.length;}
    return result;
  }
  const result: unknown[] = Array(length);
  let offset = 0;
  for (const part of parts) {for (let row = 0; row < part.length; row++) {result[offset++] = part[row];}}
  return result;
}
