import { randomUUID } from 'node:crypto';
import type { BaseFileBuilder, BaseFileContents, BaseFileFormat, RowMeta } from './base-file-write.js';
import { summarizeColumn } from './column-stats.js';
import type { WriteStat } from './commit-metadata.js';
import type { AddedKeys, WrittenFile } from './draft.js';
import { logFileName } from './file-names.js';
import type { FileSlice } from './file-view.js';
import { recordKeys } from './key-generator.js';
import type { KeyDelete } from './log-write.js';
import { encodeDataBlocks, encodeDeleteBlock, joinBlocks } from './log-write.js';
import { columnPath, valueAt } from './ordering.js';
import { constantVector } from './parquet-read.js';
import type { ColumnVector } from './parquet-read.js';
import type { ColumnSummary } from './parquet-write.js';
import type { RowMerge } from './scan.js';
import { sliceReader } from './scan.js';
import { COMMIT_SEQNO_FIELD, COMMIT_TIME_FIELD, printAvroSchema, RECORD_KEY_FIELD } from './schema.js';
import type { HudiField, HudiStruct } from './schema.js';
import { joinKey } from './storage.js';
import type { Transaction } from './transaction.js';
import { gather } from './write-batch.js';
import type { WriteBatch } from './write-batch.js';

/** @internal Rows of a batch that wait for a file to go to. */
export class RowQueue {
  private position = 0;

  constructor(readonly batch: WriteBatch, private readonly rows: readonly number[]) {}

  get left(): number {return this.rows.length - this.position;}

  take(count = Infinity): readonly number[] {
    const taken = this.rows.slice(this.position, this.position + count);
    this.position += taken.length;
    return taken;
  }
}

const chunkRows = 1 << 14;

function baseFile(partition: string, fileId: string, { name, bytes, rows, columns, bloomFilter }: BaseFileContents, more: Partial<WriteStat>): WrittenFile {
  const size = bytes.length;
  return {
    columns, ...(bloomFilter && { bloomFilter }),
    stat: {
      fileId, path: joinKey(partition, name), partitionPath: partition, numWrites: rows, numDeletes: 0, numUpdateWrites: 0, numInserts: 0, totalWriteBytes: size,
      fileSizeInBytes: size, ...more,
    },
  };
}

/** The part of a write token that is different for each file of a commit. */
const fileNumber = (token: string): string => token.slice(0, token.indexOf('-'));

/** Keys of some rows, which rows of a table without a record key get here. */
function keysOf({ keys }: WriteBatch, rows: readonly number[], instant: string, token: string, first: number): string[] {
  return keys.length > 0 ? gather(keys, rows) as string[] : rows.map((_, index) => `${instant}_${fileNumber(token)}_${first + index}`);
}

interface OpenFile {
  readonly partition: string;
  readonly fileId: string;
  readonly token: string;
  readonly builder: BaseFileBuilder;
  readonly keys: string[];
}

/** @internal Writes rows into new file groups. Rows can come a few at a time. */
export class NewFiles {
  readonly files: WrittenFile[] = [];
  readonly added: AddedKeys[] = [];
  private readonly open = new Map<string, OpenFile>();
  private readonly rowLimit: number;
  private readonly memory: number;

  /** `keepsKeys` fills `added`. With `bucketOf`, the rows of a bucket go into one file whatever its size. */
  constructor(
    private readonly transaction: Transaction, private readonly format: BaseFileFormat, private readonly keepsKeys: boolean,
    private readonly bucketOf?: ((key: string) => string) | undefined,
  ) {
    const { settings } = transaction;
    this.rowLimit = settings.flag('hoodie.copyonwrite.insert.auto.split', true) ? Infinity : settings.number('hoodie.copyonwrite.insert.split.size', 500_000, 1);
    this.memory = 4 * format.maxBytes;
  }

  async add(batch: WriteBatch, rows: Iterable<number>): Promise<void> {
    const { bucketOf } = this;
    const groups = new Map<string, Map<string, number[]>>();
    for (const row of rows) {
      const partition = batch.partitions[row] as string;
      const bucket = bucketOf ? bucketOf(batch.keys[row] as string) : '';
      let buckets = groups.get(partition);
      if (!buckets) {buckets = new Map(); groups.set(partition, buckets);}
      const own = buckets.get(bucket);
      if (own) {own.push(row);} else {buckets.set(bucket, [row]);}
    }
    for (const [partition, buckets] of groups) {for (const [bucket, own] of buckets) {await this.write(batch, partition, bucket, own);}}
  }

  private async write(batch: WriteBatch, partition: string, bucket: string, rows: readonly number[]): Promise<void> {
    const { transaction, format, open, bucketOf, rowLimit } = this;
    const { instant, signal } = transaction;
    const slot = `${partition}\n${bucket}`;
    for (let start = 0; start < rows.length;) {
      signal?.throwIfAborted();
      let file = open.get(slot);
      const chunk = rows.slice(start, start + Math.min(chunkRows, bucketOf ? Infinity : rowLimit - (file?.builder.rows ?? 0)));
      const columns = batch.columns.map((column) => gather(column, chunk));
      if (!file) {
        const token = transaction.nextToken();
        const id = randomUUID();
        const fileId = `${bucket}${id.slice(bucket.length)}-0`;
        file = { partition, fileId, token, keys: [], builder: format.create(partition, fileId, instant, token, { columns, rows: chunk.length }) };
        open.set(slot, file);
      }
      const keys = keysOf(batch, chunk, instant, file.token, file.builder.rows);
      file.builder.append({ keys }, columns, chunk.length);
      if (this.keepsKeys) {for (const key of keys) {file.keys.push(key);}}
      start += chunk.length;
      if (!bucketOf && (file.builder.size >= format.maxBytes || file.builder.rows >= rowLimit)) {
        open.delete(slot);
        await this.close(file);
      }
    }
    while (!bucketOf && open.size > 1 && [...open.values()].reduce((sum, { builder }) => sum + builder.held, 0) > this.memory) {
      const [largest] = [...open].sort(([, left], [, right]) => right.builder.held - left.builder.held) as [[string, OpenFile]];
      open.delete(largest[0]);
      await this.close(largest[1]);
    }
  }

  private async close({ partition, fileId, builder, keys }: OpenFile): Promise<void> {
    const contents = builder.finish();
    await this.transaction.writeFile(partition, contents.name, 'CREATE', contents.bytes);
    this.files.push(baseFile(partition, fileId, contents, { numInserts: contents.rows }));
    if (this.keepsKeys) {this.added.push({ partition, fileId, keys });}
  }

  async finish(): Promise<void> {
    for (const file of this.open.values()) {await this.close(file);}
    this.open.clear();
  }
}

/** @internal A changed file group, with the keys that it has less and more than before. */
export interface ChangedGroup {
  readonly file: WrittenFile;
  readonly removed: readonly string[];
  readonly added: readonly string[];
}

/** @internal Rows as they are in a file, with the meta columns in front. */
export interface StoredBatch {
  readonly rows: number;
  readonly columns: readonly ColumnVector[];
  readonly keys: ColumnVector;
}

/** @internal New values for some rows of a stored batch. Null takes the row away. */
export type Edits = ReadonlyMap<number, readonly unknown[] | null>;

/** @internal Writes changes to file groups that are there already. */
export class GroupWriter {
  /** All columns of a file. */
  readonly stored: readonly HudiField[];
  readonly metaWidth: number;

  /** `statistics` are the columns that the table keeps statistics of. */
  constructor(
    private readonly transaction: Transaction, private readonly format: BaseFileFormat, private readonly merge: RowMerge | undefined,
    private readonly statistics: readonly HudiField[],
  ) {
    this.stored = format.stored.fields;
    this.metaWidth = this.stored.length - format.schema.fields.length;
  }

  /** Reads a slice with the columns that files get, and with the key of each row. `fields` can be fewer columns, but have to make up the key. */
  async* read(slice: FileSlice, fields = this.stored): AsyncGenerator<StoredBatch, void, undefined> {
    const { transaction: { snapshot, signal, config }, merge } = this;
    const keySlot = fields.findIndex(({ name }) => name === RECORD_KEY_FIELD);
    const keyOf = keySlot < 0 ? recordKeys(config, fields) : undefined;
    for await (const { rows, columns } of sliceReader(snapshot, fields, { merge, blobContent: true, signal }).read(slice)) {
      yield { rows, columns, keys: keyOf ? Array.from({ length: rows }, (_, row) => keyOf(columns, row)) : columns[keySlot] ?? [] };
    }
  }

  /**
   * Writes a file group's rows into a new base file, with the edits that `edit` makes to them. At the end come the rows that `rest`
   * gives, and those from the queue while there is room. Without any change, nothing is written.
   */
  async rewrite(
    slice: FileSlice, edit: (batch: StoredBatch) => Edits, { rest, queue }: { readonly rest?: (() => RowQueue) | undefined; readonly queue?: RowQueue | undefined } = {},
  ): Promise<ChangedGroup | undefined> {
    const { format, transaction, metaWidth, stored } = this;
    const { instant, config } = transaction;
    const { partition, fileId, base } = slice;
    const token = transaction.nextToken();
    const removed: string[] = [];
    const added: string[] = [];
    const changes = config.cdc ? new ChangeLog(format.schema) : undefined;
    const seqno = stored.findIndex(({ name }) => name === COMMIT_SEQNO_FIELD);
    const commitTime = stored.findIndex(({ name }) => name === COMMIT_TIME_FIELD);
    let updates = 0;
    let builder: BaseFileBuilder | undefined;
    const start = (columns: readonly ColumnVector[], rows: number): BaseFileBuilder => builder ??= format.create(partition, fileId, instant, token, { columns, rows });
    for await (const batch of this.read(slice)) {
      transaction.signal?.throwIfAborted();
      const own = start(batch.columns.slice(metaWidth), batch.rows);
      const edits = edit(batch);
      const replaced = new Map<number, unknown[] | null>();
      let gone = 0;
      for (const [row, values] of edits) {
        changes?.add(batch.columns.slice(metaWidth).map((column) => column[row]), values?.slice(metaWidth));
        if (!values) {
          replaced.set(row, null);
          removed.push(batch.keys[row] as string);
          gone++;
          continue;
        }
        const newer = values.slice();
        if (metaWidth > 0) {
          newer[commitTime] = instant;
          newer[seqno] = `${instant}_${fileNumber(token)}_${own.rows + row}`;
        }
        replaced.set(row, newer);
        updates++;
      }
      const { rows, columns, keys } = gone === 0 ? batch : withoutRows(batch, replaced, gone);
      const kept = replaced.size === 0 ? columns : gone > 0 ? columns : columns.map((column, slot) => {
        const copy = Array.from(column);
        for (const [row, values] of replaced) {copy[row] = (values as unknown[])[slot];}
        return copy;
      });
      own.append(this.metaOf(kept, keys), kept.slice(metaWidth), rows);
    }
    const insert = (batch: WriteBatch, rows: readonly number[]): void => {
      if (rows.length === 0) {return;}
      const columns = batch.columns.map((column) => gather(column, rows));
      const own = start(columns, rows.length);
      const keys = keysOf(batch, rows, instant, token, own.rows);
      own.append({ keys }, columns, rows.length);
      for (const key of keys) {added.push(key);}
      if (changes) {for (const row of rows) {changes.add(undefined, batch.values(row));}}
    };
    const last = rest?.();
    if (last) {insert(last.batch, last.take());}
    const own = start(stored.slice(metaWidth).map(() => []), 0);
    while (queue && queue.left > 0 && own.size < format.maxBytes) {insert(queue.batch, queue.take(chunkRows));}
    if (updates === 0 && removed.length === 0 && added.length === 0) {return undefined;}
    const contents = own.finish();
    await transaction.writeFile(partition, contents.name, 'MERGE', contents.bytes);
    const cdcStats = changes && await this.writeChanges(partition, fileId, token, changes);
    return {
      removed, added,
      file: baseFile(partition, fileId, contents, {
        numUpdateWrites: updates, numDeletes: removed.length, numInserts: added.length, prevCommit: slice.instant, prevBaseFile: base?.name ?? '',
        ...(cdcStats && { cdcStats }),
      }),
    };
  }

  /** Writes the rows of a slice, log files included, into a new base file. The rows keep the commits that wrote them. */
  async compact(slice: FileSlice): Promise<WrittenFile> {
    const { format, transaction, stored, metaWidth } = this;
    const { partition, fileId, base, logs } = slice;
    const token = transaction.nextToken();
    let builder: BaseFileBuilder | undefined;
    const start = (columns: readonly ColumnVector[], rows: number): BaseFileBuilder => builder ??= format.create(partition, fileId, transaction.instant, token, { columns, rows });
    for await (const { rows, columns, keys } of this.read(slice)) {
      transaction.signal?.throwIfAborted();
      const data = columns.slice(metaWidth);
      start(data, rows).append(this.metaOf(columns, keys), data, rows);
    }
    const contents = start(stored.slice(metaWidth).map(() => []), 0).finish();
    await transaction.writeFile(partition, contents.name, 'MERGE', contents.bytes);
    return baseFile(partition, fileId, contents, {
      prevCommit: slice.instant, prevBaseFile: base?.name ?? '', totalLogFilesCompacted: logs.length, totalLogSizeCompacted: logs.reduce((sum, { size }) => sum + size, 0),
    });
  }

  /** The meta columns of stored rows, for a file that keeps them. */
  metaOf(columns: readonly ColumnVector[], keys: ColumnVector): RowMeta {
    const { stored } = this;
    if (this.metaWidth === 0) {return { keys };}
    const column = (name: string): ColumnVector => columns[stored.findIndex((field) => field.name === name)] as ColumnVector;
    return { keys, commitTimes: column(COMMIT_TIME_FIELD), seqnos: column(COMMIT_SEQNO_FIELD) };
  }

  private async writeChanges(partition: string, fileId: string, token: string, changes: ChangeLog): Promise<ReadonlyMap<string, number> | undefined> {
    const { transaction, format } = this;
    const contents = changes.encode(transaction.instant, format.recordName);
    if (!contents) {return undefined;}
    const name = `${logFileName(fileId, transaction.instant, 1, token)}.cdc`;
    await transaction.writeFile(partition, name, 'CREATE', contents);
    return new Map([[joinKey(partition, name), contents.length]]);
  }

  /**
   * Writes changes to a file group into a log file, which readers apply on top of the base file. Rows that the batch marks as deleted
   * become deletes that rows with a higher ordering survive. `removals` always go.
   */
  async append(slice: FileSlice, batch: WriteBatch, rows: readonly number[], removals: Iterable<string> = []): Promise<WrittenFile> {
    const { transaction, metaWidth, stored, format: { stored: struct, storedText } } = this;
    const { config, instant } = transaction;
    const { partition, fileId, base, logs } = slice;
    const token = transaction.nextToken();
    const upserts = rows.filter((row) => !batch.deleted.has(row));
    const paths = config.mergeRules().mode === 'event-time' ? config.orderingFields.flatMap((name) => columnPath(batch.fields, name) ?? []) : [];
    const ordering = (row: number): unknown => {
      const values = paths.map((path) => valueAt([(batch.columns[path.slot] as ColumnVector)[row]], { ...path, slot: 0 }));
      return values.length > 1 ? values : values[0];
    };
    const deletes: KeyDelete[] = [
      ...Array.from(removals, (key) => ({ key, partition })),
      ...rows.filter((row) => batch.deleted.has(row)).map((row) => ({ key: batch.keys[row] as string, partition, ordering: ordering(row) })),
    ];
    const blocks: Uint8Array[] = [];
    let columns = batch.columns as readonly ColumnVector[];
    if (upserts.length > 0) {
      if (metaWidth > 0) {
        const seqnos: string[] = [];
        for (const [index, row] of upserts.entries()) {seqnos[row] = `${instant}_${fileNumber(token)}_${index}`;}
        const count = batch.rows;
        columns = [constantVector(instant, count), seqnos, batch.keys, constantVector(partition, count), constantVector(fileId, count), ...batch.columns];
      }
      blocks.push(...encodeDataBlocks('avro', instant, struct, storedText, columns, upserts));
    }
    if (deletes.length > 0) {blocks.push(encodeDeleteBlock(instant, deletes, paths.map(({ type }) => type)));}
    const contents = joinBlocks(blocks);
    const name = logFileName(fileId, instant, 1, token);
    await transaction.writeFile(partition, name, 'CREATE', contents);
    const summaries = new Map<string, ColumnSummary>();
    if (upserts.length > 0) {
      for (const field of this.statistics) {
        const slot = stored.findIndex((column) => column.name === field.name);
        if (slot >= 0) {summaries.set(field.name, summarizeColumn(field, columns[slot] as ColumnVector, upserts));}
      }
    }
    return {
      columns: summaries,
      stat: {
        fileId, path: joinKey(partition, name), partitionPath: partition, prevCommit: slice.instant, numWrites: upserts.length, numDeletes: deletes.length,
        numUpdateWrites: upserts.length, numInserts: 0, totalWriteBytes: contents.length, fileSizeInBytes: contents.length, logVersion: 1, logOffset: 0,
        baseFile: base?.name ?? '', logFiles: [...logs.filter(({ cdc }) => !cdc).map((log) => log.name), name],
      },
    };
  }
}

/** @internal Writes rows of file groups into new ones. The rows keep the commits that wrote them. */
export class MovedRows {
  readonly files: WrittenFile[] = [];
  readonly added: AddedKeys[] = [];
  private open: OpenFile | undefined;

  /** `keepsKeys` fills `added`. */
  constructor(
    private readonly transaction: Transaction, private readonly format: BaseFileFormat, private readonly groups: GroupWriter, private readonly partition: string,
    private readonly keepsKeys: boolean,
  ) {}

  async add({ rows, columns, keys }: StoredBatch): Promise<void> {
    const { transaction, format, groups, partition } = this;
    transaction.signal?.throwIfAborted();
    if (rows === 0) {return;}
    const data = columns.slice(groups.metaWidth);
    if (!this.open) {
      const token = transaction.nextToken();
      const fileId = `${randomUUID()}-0`;
      this.open = { partition, fileId, token, keys: [], builder: format.create(partition, fileId, transaction.instant, token, { columns: data, rows }) };
    }
    const { builder, keys: own } = this.open;
    builder.append(groups.metaOf(columns, keys), data, rows);
    if (this.keepsKeys) {for (let row = 0; row < rows; row++) {own.push(keys[row] as string);}}
    if (builder.size >= format.maxBytes) {await this.finish();}
  }

  async finish(): Promise<void> {
    const { open, partition } = this;
    if (!open) {return;}
    this.open = undefined;
    const { fileId, builder, keys } = open;
    const contents = builder.finish();
    await this.transaction.writeFile(partition, contents.name, 'CREATE', contents.bytes);
    this.files.push(baseFile(partition, fileId, contents, { numInserts: contents.rows }));
    if (this.keepsKeys) {this.added.push({ partition, fileId, keys });}
  }
}

/** Applies edits that take rows away. */
function withoutRows({ rows, columns, keys }: StoredBatch, replaced: Edits, gone: number): StoredBatch {
  const pick = (from: ColumnVector, slot: number): unknown[] => {
    const result: unknown[] = Array(rows - gone);
    let next = 0;
    for (let row = 0; row < rows; row++) {
      const values = replaced.get(row);
      if (values === undefined || values !== null && slot < 0) {result[next++] = from[row];} else if (values !== null) {result[next++] = values[slot];}
    }
    return result;
  };
  return { rows: rows - gone, columns: columns.map(pick), keys: pick(keys, -1) };
}

/** The rows before and after each change to a file group, as `changes()` reads them back. */
class ChangeLog {
  private readonly entries: { readonly op: string; readonly before: Record<string, unknown> | null; readonly after: Record<string, unknown> | null }[] = [];

  constructor(private readonly schema: HudiStruct) {}

  private image(values: readonly unknown[] | undefined): Record<string, unknown> | null {
    return values ? Object.fromEntries(this.schema.fields.map(({ name }, index) => [name, values[index]])) : null;
  }

  add(before: readonly unknown[] | undefined, after: readonly unknown[] | undefined): void {
    this.entries.push({ op: before ? after ? 'u' : 'd' : 'i', before: this.image(before), after: this.image(after) });
  }

  encode(instant: string, recordName: string): Uint8Array | undefined {
    const { entries, schema } = this;
    if (entries.length === 0) {return undefined;}
    const type: HudiStruct = { ...schema, name: recordName };
    const struct: HudiStruct = {
      type: 'struct',
      fields: [
        { name: 'op', type: 'string', nullable: true, default: null }, { name: 'ts_ms', type: 'string', nullable: true, default: null },
        { name: 'before', type, nullable: true, default: null }, { name: 'after', type, nullable: true, default: null },
      ],
    };
    const columns = [entries.map(({ op }) => op), constantVector(instant, entries.length), entries.map(({ before }) => before), entries.map(({ after }) => after)];
    return joinBlocks(encodeDataBlocks('cdc', instant, struct, printAvroSchema(struct, 'CDC'), columns, Array.from({ length: entries.length }, (_, index) => index)));
  }
}
