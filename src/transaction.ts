import { nextInstant, sleep } from './clock.js';
import { movedStatistics } from './column-moves.js';
import { requestedDetails } from './commit-metadata.js';
import type { CommitMetadata, WriteStat } from './commit-metadata.js';
import { checkConflicts } from './conflicts.js';
import { schemaName, statsVersion } from './create-table.js';
import type { Draft } from './draft.js';
import { HudiCommitConflictError, HudiError, UnsupportedHudiFeatureError } from './errors.js';
import { expressionChanges, expressionEntries, expressionIndexes } from './expression-index.js';
import { Heartbeat } from './heartbeat.js';
import { IndexDefinitions } from './index-definitions.js';
import { checkIndexes, indexChanges, statisticsFields, withSchema } from './index-update.js';
import type { InstantAction, StoredInstant } from './instant.js';
import { acquireLock } from './locks.js';
import type { HudiLock } from './locks.js';
import { Markers, removeMarkers } from './markers.js';
import type { Marker } from './markers.js';
import { MetadataPartition, MetadataTable } from './metadata-table.js';
import { MetadataWriter } from './metadata-write.js';
import { mapParallel } from './parallel.js';
import { markPartition } from './partition-files.js';
import { pendingRollbacks, rollbackFailedWrites } from './rollback.js';
import { EVOLVED_SCHEMA_KEY, printEvolvedSchema, saveHistory, schemaHistory, withVersion } from './schema-evolution.js';
import { fieldOf, printAvroSchema } from './schema.js';
import type { HudiField, HudiStruct } from './schema.js';
import { secondaryChanges, secondaryIndexes } from './secondary-index.js';
import { Settings } from './settings.js';
import { Snapshot } from './snapshot.js';
import { joinKey, requireWritable } from './storage.js';
import type { WritableStorage } from './storage.js';
import { checkReadable, noTable, readTableConfig } from './table-config.js';
import type { TableConfig } from './table-config.js';
import { SCHEMA_KEY } from './table-schema.js';
import { isRecord } from './text.js';
import { encodeCommit, noCommitDetails, TimelineWriter } from './timeline-write.js';
import { loadTimeline } from './timeline.js';
import type { Timeline } from './timeline.js';
import type { WriteContext } from './write-context.js';

/** @internal Rejects tables that this package only reads. */
export function checkWritable(config: TableConfig, location: string): void {
  checkReadable(config, location);
  const { version } = config;
  if (version < 8) {throw new UnsupportedHudiFeatureError(`The table at ${location} has version ${version}. Writing needs version 8 or 9, which Hudi 1.0 and later upgrade to`);}
  const format = config.get('hoodie.table.base.file.format')?.toUpperCase() ?? 'PARQUET';
  if (format !== 'PARQUET') {throw new UnsupportedHudiFeatureError(`The table at ${location} has ${format} base files. Writing needs Parquet`);}
  if (config.dropsPartitionColumns) {throw new UnsupportedHudiFeatureError(`The files of the table at ${location} leave out the partition columns. Such a table is only read`);}
  if (config.get('hoodie.bootstrap.base.path')) {throw new UnsupportedHudiFeatureError(`The table at ${location} is a bootstrapped one, which is only read`);}
  checkIndexes(config);
}

/** @internal A restore that began and did not come to its end. */
export function pendingRestore(timeline: Timeline): StoredInstant | undefined {
  return timeline.of('restore').find(({ state }) => state !== 'completed');
}

/** @internal The table as a writer finds it under the lock. */
export async function openForWrite(
  storage: WritableStorage, given: ReadonlyMap<string, string>, signal?: AbortSignal, restores = false,
): Promise<{ timeline: Timeline; settings: Settings }> {
  const config = await readTableConfig(storage, signal);
  if (!config) {throw noTable(storage.location);}
  checkWritable(config, storage.location);
  const timeline = await loadTimeline(storage, config, signal);
  const pending = restores ? undefined : pendingRestore(timeline);
  if (pending) {
    const plan = await requestedDetails(timeline, pending, signal).catch(() => undefined);
    const target = isRecord(plan) && typeof plan.savepointToRestoreTimestamp === 'string' ? plan.savepointToRestoreTimestamp : undefined;
    throw new HudiError('INVALID_OPERATION', `A restore of ${storage.location} did not finish. Run ${target === undefined ? 'it' : `restore('${target}')`} again`);
  }
  return { timeline, settings: new Settings(config, given) };
}

/** @internal */
export async function withLock<Result>(context: WriteContext, settings: Settings, task: (lock: HudiLock) => Promise<Result>): Promise<Result> {
  const lock = await acquireLock(requireWritable(context.storage), settings, context.lock, context.signal);
  try {return await task(lock);} finally {await lock.release();}
}

/** @internal A write between the moment its instant is on the timeline and its commit. */
export class Transaction {
  private readonly markers: Markers;
  private readonly partitions = new Map<string, Promise<void>>();
  private readonly created: string[] = [];
  private fileCount = 0;

  constructor(
    readonly storage: WritableStorage, readonly snapshot: Snapshot, readonly settings: Settings, readonly definitions: IndexDefinitions,
    readonly instant: string, readonly action: InstantAction, readonly heartbeat: Heartbeat, readonly signal: AbortSignal | undefined,
  ) {
    this.markers = new Markers(storage, instant);
  }

  get config(): TableConfig {return this.settings.config;}

  /** The next file's write token. Its first part also numbers the rows of the file. */
  nextToken(): string {return `${this.fileCount++}-0-0`;}

  /** Writes a data file that is known to others as one of this commit before it exists. */
  async writeFile(partition: string, name: string, kind: Marker['kind'], contents: Uint8Array): Promise<void> {
    const { signal, storage } = this;
    signal?.throwIfAborted();
    const path = joinKey(partition, name);
    await this.markers.add([{ path, kind }]);
    let marked = this.partitions.get(partition);
    if (!marked) {
      marked = markPartition(storage, partition, this.instant, signal);
      this.partitions.set(partition, marked);
    }
    await marked;
    this.created.push(path);
    await storage.replace(path, contents, signal);
  }

  /**
   * Takes back everything, as if the write had never begun. Whatever it cannot take back is left to the next writer. With `keepsPlan`
   * the instant stays on the timeline as one that has not begun.
   */
  async abort(keepsPlan = false): Promise<void> {
    const { storage, config, instant, action, created } = this;
    try {
      await mapParallel(created, 32, async (path) => storage.remove(path));
      if (config.metadataPartitions.length > 0) {await new MetadataWriter(storage, config).undo(instant, config.writtenMetadataPartitions);}
      const timeline = new TimelineWriter(storage, config);
      await (keepsPlan ? timeline.withdraw(instant, action) : timeline.remove(instant, action));
      await removeMarkers(storage, instant);
    } catch {/* The next writer rolls the instant back. */}
    await this.heartbeat.stop();
  }
}

/** @internal What a write asks the timeline for. */
export interface TransactionStart {
  readonly action: 'commit' | 'deltacommit' | 'replacecommit';
  /** Hudi's name for what is being done, such as `UPSERT`. */
  readonly operation: string;
  /** Contents of the requested file. */
  readonly plan?: Uint8Array | undefined;
}

/** @internal The table under its lock. */
export interface Opened {
  readonly storage: WritableStorage;
  readonly timeline: Timeline;
  readonly settings: Settings;
}

/** @internal Does something under the table's lock, after cleaning up behind writers that are gone. */
export async function enter<Result>(
  context: WriteContext, task: (opened: Opened) => Promise<Result>, { restores = false }: { readonly restores?: boolean } = {},
): Promise<Result> {
  const { signal, given } = context;
  const storage = requireWritable(context.storage);
  const known = await readTableConfig(storage, signal);
  if (!known) {throw noTable(storage.location);}
  checkWritable(known, storage.location);
  return withLock(context, new Settings(known, given), async () => {
    const { timeline, settings } = await openForWrite(storage, given, signal, restores);
    const isChanged = !pendingRestore(timeline) && await rollbackFailedWrites(timeline, storage, settings, signal);
    return task({ storage, settings, timeline: isChanged ? await loadTimeline(storage, timeline.config, signal) : timeline });
  });
}

/** @internal An instant that is on the timeline as a running one. */
export interface Begun extends Opened {
  readonly instant: string;
  readonly action: InstantAction;
  readonly heartbeat: Heartbeat;
}

/** @internal */
export async function transactionOf({ storage, timeline, settings, instant, action, heartbeat }: Begun, keepsPlan: boolean, signal: AbortSignal | undefined): Promise<Transaction> {
  try {
    const [latest, definitions] = await Promise.all([Snapshot.at(timeline, { signal }), IndexDefinitions.load(storage, timeline.config, signal)]);
    // A plan from before a change of columns is carried out with those that the table had then, as files go by the schema of their instant.
    const snapshot = await latest.inSchemaOf(instant, signal);
    // Fails on indexes that cannot be kept up to date before anything is written.
    const { stored: { fields } } = snapshot;
    secondaryIndexes(timeline.config, definitions, fields);
    expressionIndexes(timeline.config, definitions, fields, settings);
    return new Transaction(storage, snapshot, settings, definitions, instant, action, heartbeat, signal);
  } catch (error) {
    await new Transaction(storage, undefined as never, settings, undefined as never, instant, action, heartbeat, signal).abort(keepsPlan);
    throw error;
  }
}

/** Puts a new instant on the timeline. */
async function begin(context: WriteContext, startOf: (config: TableConfig) => TransactionStart): Promise<{ transaction: Transaction; start: TransactionStart }> {
  const begun = await enter(context, async (opened) => {
    const { storage, timeline, settings } = opened;
    const { config } = timeline;
    const start = startOf(config);
    const { action, operation, plan } = start;
    const instant = nextInstant(config.zone, timeline.latestTime);
    const writer = new TimelineWriter(storage, config);
    const heartbeat = await Heartbeat.start(storage, instant, settings);
    try {
      await writer.request(instant, action, plan);
      await writer.start(instant, action, encodeCommit(action, { ...noCommitDetails, operation }));
    } catch (error) {
      await writer.remove(instant, action).catch(() => undefined);
      await heartbeat.stop();
      throw error;
    }
    return { ...opened, instant, action, heartbeat, start };
  });
  return { transaction: await transactionOf(begun, false, context.signal), start: begun.start };
}

function byPartition(files: Draft['files']): Map<string, WriteStat[]> {
  const stats = new Map<string, WriteStat[]>();
  for (const { stat } of files) {
    const own = stats.get(stat.partitionPath);
    if (own) {own.push(stat);} else {stats.set(stat.partitionPath, [stat]);}
  }
  return stats;
}

/** @internal The table's schema in the form in which commits carry it. */
export function schemaText(config: TableConfig, schema: HudiStruct): string {
  return printAvroSchema(schema, schema.name ?? schemaName(config));
}

/** @internal How a pending instant becomes a commit. */
export interface Completion {
  /** What the completed instant is called. */
  readonly action: TransactionStart['action'];
  readonly operation: string;
  readonly compacted?: boolean | undefined;
  /** Whether what was written still fits the table, as it is under the lock. */
  readonly check: (now: Snapshot) => Promise<void>;
}

/** @internal Makes what a transaction wrote visible, if it still fits the table. */
export async function publish(context: WriteContext, transaction: Transaction, draft: Draft, { action, operation, compacted = false, check }: Completion): Promise<void> {
  const { storage, snapshot, instant, heartbeat, signal } = transaction;
  // Rows that only move to other files keep their values.
  const [values, entries] = await Promise.all([
    compacted || operation === 'CLUSTER' ? [] : secondaryChanges(snapshot, transaction.definitions, draft, instant, context.merge, signal),
    expressionEntries(snapshot, transaction.definitions, draft, instant, transaction.settings, signal),
  ]);
  await withLock(context, transaction.settings, async (lock) => {
    signal?.throwIfAborted();
    const { timeline, settings } = await openForWrite(storage, context.given, signal);
    const { config } = timeline;
    const own = timeline.instants.find(({ time }) => time === instant);
    const isTargeted = [...(await pendingRollbacks(timeline, storage, signal)).values()].some((plan) => plan?.time === instant);
    if (own?.state !== 'inflight' || isTargeted || heartbeat.isExpired) {
      throw new HudiCommitConflictError(`Another writer took commit ${instant} for a failed one and rolled it back`);
    }
    const [now, metadata, known] = await Promise.all([
      Snapshot.at(timeline, { metadata: false, signal }), MetadataTable.open(timeline, signal, true), IndexDefinitions.load(storage, config, signal),
    ]);
    await check(now);
    if (!sameSchema(now, snapshot) && (draft.columns || !sameSchema(await now.inSchemaOf(instant, signal), snapshot))) {
      throw new HudiCommitConflictError(`Another writer changed the columns of the table while commit ${instant} was being written. Nothing of ${instant} is visible`);
    }
    const newIndex = (): Error => new HudiCommitConflictError(`The table got a new index while commit ${instant} was being written. Nothing of ${instant} is visible`);
    const isNew = (name: string): boolean => !transaction.config.writtenMetadataPartitions.includes(name)
      || name !== MetadataPartition.columnStats && !known.same(transaction.definitions, name);
    if (config.writtenMetadataPartitions.some(isNew)) {throw newIndex();}
    const { columns } = draft;
    if (metadata) {
      let definitions = known;
      if (columns) {
        definitions = withSchema(definitions, config, snapshot.schema, columns.schema, settings, columns.moved);
        if (definitions.names.length > 0) {await definitions.save(storage, config);}
      }
      const fields = statisticsFields(config, columns?.schema ?? now.schema, definitions, settings);
      const sourceOf = await sourcesOf(transaction, now);
      const collected = new Set(statisticsFields(config, snapshot.schema, transaction.definitions, transaction.settings).map(({ name }) => name));
      const isUnknown = (field: HudiField): boolean => {
        const source = sourceOf(field);
        return source !== undefined && !collected.has(source.name);
      };
      if (draft.files.length > 0 && fields.some(isUnknown)) {throw newIndex();}
      const update = { instant, draft, now, metadata, fields, sourceOf, definitions };
      const isIndexed = new Set(fields.map(({ name }) => name));
      const moved = columns ? await movedStatistics(now, metadata, columns.moved.filter(({ field }) => isIndexed.has(field.name)), statsVersion(config, definitions), signal) : [];
      const changes = [
        ...(await indexChanges(update)).filter(({ partition }) => !moved.some((other) => other.partition === partition)), ...moved,
        ...values.filter(({ partition }) => metadata.has(partition)), ...await expressionChanges(entries, update),
      ];
      await new MetadataWriter(storage, config).commit(instant, changes, metadata);
    }
    const versions = columns ? columns.versions : snapshot.versions && { current: snapshot.versions.current, before: [] };
    if (versions) {
      const history = withVersion(columns ? versions.before : await schemaHistory(timeline, signal), versions.current);
      await saveHistory(storage, timeline, instant, nextInstant(config.zone, timeline.latestTime), history);
    }
    const details: CommitMetadata = {
      stats: byPartition(draft.files), replaced: draft.replaced ?? new Map(), operation, compacted,
      extra: new Map([
        [SCHEMA_KEY, schemaText(config, columns?.schema ?? snapshot.schema)], ...(versions ? [[EVOLVED_SCHEMA_KEY, printEvolvedSchema(versions.current)] as const] : []), ...draft.extra ?? [],
      ]),
    };
    if (!lock.isHeld()) {throw new HudiError('LOCK_TIMEOUT', `The lock of ${storage.location} was lost before commit ${instant} could complete`);}
    const completion = nextInstant(config.zone, timeline.latestTime);
    await complete(new TimelineWriter(storage, config), instant, action, completion, encodeCommit(action, details));
    const after = timeline.with({ time: instant, action, state: 'completed', completionTime: completion, fileName: `${instant}_${completion}.${action}` });
    context.onPublished?.({ context, timeline: after, metadata: metadata?.timeline });
  });
}

const sameSchema = (left: Snapshot, right: Snapshot): boolean =>
  (left.versions?.current.version ?? '0') === (right.versions?.current.version ?? '0') && JSON.stringify(left.schema) === JSON.stringify(right.schema);

/** Finds what the columns of the table were when a writer began. */
async function sourcesOf({ snapshot, instant }: Transaction, now: Snapshot): Promise<(field: HudiField) => HudiField | undefined> {
  const { stored } = snapshot;
  const written = await now.versions?.at(instant);
  return ({ name }) => {
    const id = now.versions && written && fieldOf(now.versions.current, name)?.id;
    return fieldOf(stored, id === undefined ? name : written?.fields.find((field) => field.id === id)?.name ?? '');
  };
}

/** A write that failed may have arrived all the same. */
async function complete(timeline: TimelineWriter, instant: string, action: InstantAction, completion: string, contents: Uint8Array): Promise<void> {
  try {await timeline.complete(instant, action, completion, contents);} catch (error) {
    let found: boolean;
    try {found = await timeline.storage.stat(joinKey(timeline.config.timelineFolder, `${instant}_${completion}.${action}`)) !== undefined;} catch {
      throw new UnknownOutcomeError(instant, error);
    }
    if (!found) {throw error;}
  }
}

/** The storage did not say whether the commit arrived, so its files have to stay. */
class UnknownOutcomeError extends HudiError<'IO_FAILURE'> {
  constructor(instant: string, cause: unknown) {
    super('IO_FAILURE', `The storage failed while commit ${instant} was completed. Look for it in the table's history before you repeat the write`, { cause });
  }
}

/** @internal Runs a transaction to its end. `run` says whether it published anything, and what it wrote goes away if not. */
export async function conclude(transaction: Transaction, run: () => Promise<boolean>, keepsPlan = false): Promise<boolean> {
  const { heartbeat, storage, instant } = transaction;
  try {
    if (!await run()) {
      await transaction.abort(keepsPlan);
      return false;
    }
  } catch (error) {
    if (error instanceof UnknownOutcomeError) {await heartbeat.stop();} else {await transaction.abort(keepsPlan);}
    throw error;
  }
  await heartbeat.stop();
  await removeMarkers(storage, instant);
  return true;
}

/** How often a write runs again after a conflict. */
const retries = 'hoodie.write.num.retries.on.conflict.failures';

/**
 * @internal Runs a write: `work` writes files and says what changes. When another writer got ahead with a change to the same rows,
 * the write runs again on the new state, as long as `canRepeat` allows it. Returns the instant, or undefined when there was nothing to write.
 */
export async function transact(
  context: WriteContext, startOf: (config: TableConfig) => TransactionStart, work: (transaction: Transaction) => Promise<Draft | undefined>,
  canRepeat: () => boolean = () => true,
): Promise<string | undefined> {
  for (let attempt = 1; ; attempt++) {
    const { transaction, start: { action, operation } } = await begin(context, startOf);
    const { snapshot, instant, signal, settings } = transaction;
    try {
      const isDone = await conclude(transaction, async () => {
        const draft = await work(transaction);
        if (draft) {await publish(context, transaction, draft, { action, operation, check: (now) => checkConflicts(snapshot, now, draft, instant, signal) });}
        return draft !== undefined;
      });
      return isDone ? instant : undefined;
    } catch (error) {
      if (!(error instanceof HudiCommitConflictError) || !canRepeat() || attempt > settings.number(retries, 9)) {throw error;}
      // Writers that got in each other's way come back at different times.
      await sleep(Math.random() * Math.min(5000, 50 * 2 ** attempt), signal);
    }
  }
}
