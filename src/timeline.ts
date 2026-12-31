import { compileDecoder } from './avro-binary.js';
import { corrupt, HudiError } from './errors.js';
import type { BaseFile, LogFile } from './file-names.js';
import { completedAction, isAction, parseInstantFile } from './instant.js';
import type { InstantAction, StoredInstant } from './instant.js';
import { blockSchema, decodeAvroRows, readLogBlocks } from './log-format.js';
import { mapParallel } from './parallel.js';
import { ParquetFile, storageSource } from './parquet-read.js';
import type { HudiField } from './schema.js';
import { joinKey, readIfExists } from './storage.js';
import type { HudiStorage } from './storage.js';
import type { TableConfig } from './table-config.js';
import { decodeUtf8, isRecord } from './text.js';

const writeActions: ReadonlySet<InstantAction> = new Set([
  'commit', 'deltacommit', 'replacecommit', 'compaction', 'logcompaction', 'clustering',
]);
/** @internal Whether an instant is a completed commit. */
export const isCommit = ({ action, state }: StoredInstant): boolean => state === 'completed' && writeActions.has(action);
/** @internal The metadata table begins its parts with instants before all others. */
export const FIRST_INSTANTS = '00000000000000';
const stateOrder = { requested: 0, inflight: 1, completed: 2 } as const;
type Clock = 'requested' | 'completion';

function compareText(left: string, right: string): number {
  return left < right ? -1 : left > right ? 1 : 0;
}

function compareInstants(left: StoredInstant, right: StoredInstant): number {
  return compareText(left.time, right.time) || compareText(completedAction(left.action), completedAction(right.action));
}

/** @internal The first position strictly after a requested instant in an ordered timeline. */
export function afterInstant(instants: readonly StoredInstant[], time: string): number {
  let low = 0, high = instants.length;
  while (low < high) {
    const middle = Math.floor((low + high) / 2);
    if ((instants[middle] as StoredInstant).time <= time) {low = middle + 1;} else {high = middle;}
  }
  return low;
}

/** Savepoints can leave active commits anywhere in the archive. During archival both copies can be visible. */
function mergeCompleted(timeline: Timeline, archived: readonly StoredInstant[]): StoredInstant[] {
  const result: StoredInstant[] = [];
  // An old handle can first open the archive after many more commits have moved into it.
  const last = timeline.commits.at(-1)?.time ?? '';
  let index = 0;
  for (const item of timeline.instants) {
    while (index < archived.length) {
      const older = archived[index] as StoredInstant;
      const order = compareInstants(older, item);
      if (older.time >= last || order > 0) {break;}
      // The active state wins, including writes that were still pending when this handle opened.
      if (order < 0) {result.push(older);}
      index++;
    }
    if (item.state === 'completed') {result.push(item);}
  }
  return result;
}

/** @internal The table's actions, oldest first, each in its latest state. */
export class Timeline {
  readonly instants: readonly StoredInstant[];
  /** Active commits, oldest first. Maintenance only operates on these. */
  readonly commits: readonly StoredInstant[];
  readonly firstPendingWrite: string | undefined;
  private readonly completionTimes = new Map<string, string>();
  private readonly times = new Set<string>();
  /** Everything before it was archived, so it is complete. */
  readonly start: string;
  private archive: Promise<readonly StoredInstant[]> | undefined;
  private completed: readonly StoredInstant[] | undefined;
  private mergedCommits: readonly StoredInstant[] | undefined;
  private mergedCleans: readonly StoredInstant[] | undefined;

  constructor(
    readonly storage: HudiStorage, readonly config: TableConfig, stored: Iterable<StoredInstant>,
    private readonly loadArchive: () => Promise<readonly StoredInstant[]> = async () => [],
    private readonly archiveEnd?: (clock: Clock) => Promise<string | undefined>,
  ) {
    const latest = new Map<string, StoredInstant>();
    for (const instant of stored) {
      const key = `${instant.time} ${completedAction(instant.action)}`;
      const other = latest.get(key);
      if (!other || stateOrder[other.state] <= stateOrder[instant.state]) {latest.set(key, instant);}
    }
    this.instants = [...latest.values()].sort(compareInstants);
    this.commits = this.instants.filter(isCommit);
    this.firstPendingWrite = this.instants.find(({ state, action }) => state !== 'completed' &&
      (action === 'commit' || action === 'deltacommit' || action === 'replacecommit'))?.time;
    for (const { time, action, state, completionTime } of this.instants) {
      this.times.add(time);
      // A savepoint shares the time of the commit that it keeps.
      if (state === 'completed' && !(action === 'savepoint' && this.completionTimes.has(time))) {this.completionTimes.set(time, completionTime ?? time);}
    }
    // Hudi leaves saved commits on the active timeline when everything around them is archived.
    const saved = new Set(this.instants.filter(({ action }) => action === 'savepoint').map(({ time }) => time));
    // An index that is built later begins with the first instant there is.
    const own = this.writes.filter(({ time }) => !time.startsWith(FIRST_INSTANTS));
    // A restore can leave only saved commits.
    this.start = (own.find(({ time }) => !saved.has(time)) ?? own.at(-1))?.time ?? '';
  }

  /** The timeline with one more instant. */
  with(instant: StoredInstant): Timeline {
    return new Timeline(this.storage, this.config, [...this.instants, instant], this.loadArchive, this.archiveEnd);
  }

  /** The timeline as if some instants had never been there. */
  without(times: ReadonlySet<string>): Timeline {
    return new Timeline(this.storage, this.config, this.instants.filter(({ time }) => !times.has(time)), this.loadArchive, this.archiveEnd);
  }

  /** Commits and services that change data files, pending ones included. */
  get writes(): StoredInstant[] {
    return this.instants.filter(({ action }) => writeActions.has(action));
  }

  /** Completed actions in requested order, preferring the active copy of each action. */
  async allCompleted(): Promise<readonly StoredInstant[]> {
    if (this.completed) {return this.completed;}
    const archived = await this.archived();
    return this.completed ??= mergeCompleted(this, archived);
  }

  /** An old savepoint can be removed before its commit is archived. The active timeline then has a gap. */
  private async mayHaveArchiveAfter(time: string, clock: Clock = 'requested'): Promise<boolean> {
    if (time < this.start) {return true;}
    if (clock === 'requested' && time >= (this.commits.at(-1)?.time ?? '')) {return false;}
    if (this.completed) {return true;}
    const end = await this.archiveEnd?.(clock);
    // A requested-time cursor has to find the anchor itself. A completion range excludes its lower bound.
    return end === undefined || end > time || (clock === 'requested' && end === time);
  }

  /** Historical change reads may check the same timeline for each file group on either side of a commit. */
  async cleansAfter(time: string): Promise<readonly StoredInstant[]> {
    if (!this.mergedCleans && await this.mayHaveArchiveAfter(time)) {
      const actions = await this.allCompleted();
      this.mergedCleans ??= actions.filter(({ action }) => action === 'clean');
    }
    const cleans = this.mergedCleans ?? this.of('clean', 'completed');
    return cleans.slice(afterInstant(cleans, time));
  }

  /** Ordered commits for a read starting at an instant. May include earlier commits for seeking. */
  async commitsFrom(time = '', clock: Clock = 'requested'): Promise<readonly StoredInstant[]> {
    if (this.mergedCommits) {return this.mergedCommits;}
    if (!this.commits.length || !await this.mayHaveArchiveAfter(time, clock)) {return this.commits;}
    const all = await this.allCompleted();
    return this.mergedCommits ??= all.filter(isCommit);
  }

  /** The latest known commit up to a bound. Historical snapshots load the archive before calling this. */
  commitAt(until: string): StoredInstant | undefined {
    const commits = this.mergedCommits ?? this.commits;
    return commits[afterInstant(commits, until) - 1];
  }

  /** Completed commits up to an instant, newest first. Goes on in the archive. */
  async *commitsBack(until: string | undefined): AsyncGenerator<StoredInstant> {
    const last = this.commits.at(-1);
    if (!last) {return;}
    const bound = until ?? last.time;
    // Schema discovery usually stops in the active suffix. Defer archive reads until that suffix runs out.
    let emitted = 0;
    for (let i = afterInstant(this.commits, bound) - 1; i >= 0; i--) {
      const item = this.commits[i] as StoredInstant;
      if (item !== last && item.time !== bound && await this.mayHaveArchiveAfter(item.time)) {break;}
      yield item;
      emitted++;
    }
    const commits = await this.commitsFrom();
    for (let i = afterInstant(commits, bound) - emitted - 1; i >= 0; i--) {
      yield commits[i] as StoredInstant;
    }
  }

  /** The last time that the timeline knows. New instants have to be later. */
  get latestTime(): string {
    return this.instants.reduce((latest, { time, completionTime = '' }) => time > latest || completionTime > latest ? time > completionTime ? time : completionTime : latest, '');
  }

  of(action: InstantAction, state?: StoredInstant['state']): StoredInstant[] {
    return this.instants.filter((instant) => instant.action === action && (state === undefined || instant.state === state));
  }

  has(time: string): boolean {
    return this.times.has(time) || time.length === 17 && time.endsWith('999') && this.times.has(time.slice(0, -3));
  }

  isCompleted(time: string): boolean {
    return this.completionTimes.has(time) || time < this.start;
  }

  /** Undefined for a pending instant, and for an archived one that {@link loadCompletionTimes} did not cover. */
  completionTime(time: string): string | undefined {
    return this.completionTimes.get(time);
  }

  /** Resolve missing file instants against the archive. A gap alone is no proof that a write completed. */
  async loadCompletionTimes(files: readonly (BaseFile | LogFile)[]): Promise<void> {
    const last = this.commits.at(-1)?.time;
    if (!last) {return;}
    for (const { instant, kind } of files) {
      if (instant >= last || this.times.has(instant)) {continue;}
      // Only versioned logs need the precise completion time of a file known to predate the active timeline.
      if (instant < this.start && (kind !== 'log' || this.config.version < 8)) {continue;}
      await this.archived();
      return;
    }
  }

  /** Completed instants that moved to the archive, oldest first. */
  archived(): Promise<readonly StoredInstant[]> {
    this.archive ??= this.loadArchive().then((items) => {
      const last = this.commits.at(-1)?.time ?? '';
      for (const item of items) {
        if (item.time < last && isCommit(item) && !this.times.has(item.time)) {
          this.completionTimes.set(item.time, item.completionTime ?? item.time);
        }
      }
      return items;
    }).catch((error: unknown) => {
      this.archive = undefined;
      throw error;
    });
    return this.archive;
  }

  /** The contents of an instant's file. Empty for instants that carry none. */
  async contents(instant: StoredInstant, signal?: AbortSignal): Promise<Uint8Array> {
    if (instant.archived) {return instant.archived.metadata ?? new Uint8Array();}
    try {return await this.storage.read(joinKey(this.config.timelineFolder, instant.fileName), undefined, signal);} catch (error) {
      if (instant.state !== 'completed' || this.config.layout < 2 || !(error instanceof HudiError) || error.code !== 'FILE_NOT_FOUND') {throw error;}
      // Another writer may have archived the instant since the timeline was read.
      const moved = (await this.archived()).find(({ time, action }) => time === instant.time && action === instant.action);
      if (!moved) {throw error;}
      return moved.archived?.metadata ?? new Uint8Array();
    }
  }
}

/** @internal Lists the active timeline. */
export async function loadTimeline(storage: HudiStorage, config: TableConfig, signal?: AbortSignal): Promise<Timeline> {
  const folder = config.timelineFolder;
  const instants: StoredInstant[] = [];
  const entries = await storage.list(folder, signal);
  for (const { name, directory, modifiedAt } of entries) {
    if (directory) {continue;}
    const instant = parseInstantFile(name, modifiedAt, config.zone);
    if (instant) {instants.push(instant);}
  }
  const history = config.archiveFolder;
  if (config.layout < 2) {return new Timeline(storage, config, instants, () => loadArchivedLog(storage, history, signal));}
  // A recent cursor only needs the upper bound from the manifest.
  const child = history.slice(folder.length + 1).split('/')[0];
  const hasHistory = entries.some(({ name, directory }) => directory && name === child);
  const ends = new Map<Clock, Promise<string | undefined>>();
  const archiveEnd = (clock: Clock) => {
    if (!hasHistory) {return Promise.resolve('');}
    let end = ends.get(clock);
    if (!end) {
      end = lastArchivedTime(storage, history, clock, signal);
      end.catch(() => {ends.delete(clock);});
      ends.set(clock, end);
    }
    return end;
  };
  return new Timeline(storage, config, instants, () => loadHistory(storage, history, signal), archiveEnd);
}

async function openHistoryFile(storage: HudiStorage, folder: string, { fileName, fileLen }: HistoryFile, signal?: AbortSignal): Promise<ParquetFile> {
  const key = `${folder}/${fileName}`;
  const size = fileLen || (await storage.stat(key, signal))?.size || 0;
  return ParquetFile.open(storageSource(storage, key, size, signal));
}

async function lastArchivedTime(storage: HudiStorage, folder: string, clock: Clock, signal?: AbortSignal): Promise<string | undefined> {
  const { files } = await readHistoryManifest(storage, folder, signal);
  if (clock === 'completion') {
    // Archive names bound requested times only. An earlier writer can finish later.
    const ends = await mapParallel(files, 8, async (entry) => {
      const file = await openHistoryFile(storage, folder, entry, signal);
      let end = '';
      for (const group of file.groups) {
        const range = file.ranges(group)('completionTime', 'string');
        if (!range || range.nulls || typeof range.max !== 'string') {return undefined;}
        if (range.max > end) {end = range.max;}
      }
      return end;
    });
    return ends.includes(undefined) ? undefined : ends.sort().at(-1) ?? '';
  }
  let latest = '';
  for (const { fileName } of files) {
    const end = /^\d+_(\d+)_\d+\.parquet$/u.exec(fileName)?.[1];
    if (!end) {return undefined;}
    if (end > latest) {latest = end;}
  }
  return latest;
}

/** @internal */
export const historyFields: readonly HudiField[] = [
  { name: 'instantTime', type: 'string', nullable: true }, { name: 'completionTime', type: 'string', nullable: true },
  { name: 'action', type: 'string', nullable: true }, { name: 'metadata', type: 'binary', nullable: true },
  { name: 'plan', type: 'binary', nullable: true },
];

/** @internal One file of the history, as its manifest lists it. */
export interface HistoryFile {
  readonly fileName: string;
  readonly fileLen: number;
}

/** @internal A manifest of the history folder, by default the newest. */
export async function readHistoryManifest(
  storage: HudiStorage, folder: string, signal?: AbortSignal, wanted?: number,
): Promise<{ readonly version: number; readonly files: readonly HistoryFile[] }> {
  const pointer = wanted === undefined ? await readIfExists(storage, `${folder}/_version_`, signal) : undefined;
  let version = wanted ?? (pointer ? Number(decodeUtf8(pointer).trim()) : -1);
  if (!Number.isSafeInteger(version) || version < 0) {
    version = (await storage.list(folder, signal)).reduce((highest, { name }) => {
      const match = /^manifest_(\d+)$/u.exec(name);
      return match ? Math.max(highest, Number(match[1])) : highest;
    }, -1);
  }
  if (version < 0) {return { version: -1, files: [] };}
  const manifest = JSON.parse(decodeUtf8(await storage.read(`${folder}/manifest_${version}`, undefined, signal))) as unknown;
  const files = isRecord(manifest) && Array.isArray(manifest.files) ? manifest.files as unknown[] : [];
  return {
    version,
    files: files.map((file) => {
      if (!isRecord(file) || typeof file.fileName !== 'string') {throw corrupt('The timeline history has an invalid manifest');}
      return { fileName: file.fileName, fileLen: Number(file.fileLen ?? 0) };
    }),
  };
}

function archivedBytes(metadata: unknown, plan: unknown): NonNullable<StoredInstant['archived']> {
  return { ...(metadata instanceof Uint8Array && { metadata }), ...(plan instanceof Uint8Array && { plan }) };
}

async function loadHistory(storage: HudiStorage, folder: string, signal?: AbortSignal): Promise<StoredInstant[]> {
  const { files } = await readHistoryManifest(storage, folder, signal);
  const instants = new Map<string, StoredInstant>();
  const loaded = await mapParallel(files, 8, async (entry) => {
    const file = await openHistoryFile(storage, folder, entry, signal);
    const rows: StoredInstant[] = [];
    for (const group of file.groups) {
      const [times, completions, actions, metadata, plans] = await file.readGroup(group, historyFields, signal);
      for (let row = 0; row < group.rows; row++) {
        const action = actions?.[row];
        if (typeof action !== 'string' || !isAction(action)) {continue;}
        const time = String(times?.[row]);
        rows.push({
          time, action, state: 'completed', completionTime: String(completions?.[row] ?? time), fileName: '',
          archived: archivedBytes(metadata?.[row], plans?.[row]),
        });
      }
    }
    return rows;
  });
  for (const row of loaded.flat()) {instants.set(`${row.time} ${row.action}`, row);}
  return [...instants.values()].sort(compareInstants);
}

const archivedDetails = [
  'hoodieCommitMetadata', 'hoodieReplaceCommitMetadata', 'hoodieCleanMetadata', 'hoodieRollbackMetadata', 'hoodieSavePointMetadata',
  'hoodieIndexCommitMetadata',
] as const;

async function loadArchivedLog(storage: HudiStorage, folder: string, signal?: AbortSignal): Promise<StoredInstant[]> {
  const instants = new Map<string, StoredInstant>();
  for (const { name, size } of await storage.list(folder, signal)) {
    if (!name.startsWith('.commits_.archive')) {continue;}
    for await (const block of readLogBlocks(storageSource(storage, `${folder}/${name}`, size, signal))) {
      if (block.kind !== 'avro') {continue;}
      const rows = decodeAvroRows(await block.content(), compileDecoder(blockSchema(block)));
      for (const row of rows) {
        const record = row as Record<string, unknown>;
        const { commitTime: time, actionType, actionState, stateTransitionTime } = record;
        const action = typeof actionType === 'string' ? completedAction(actionType as InstantAction) : undefined;
        if (typeof time !== 'string' || action === undefined || !isAction(action) || actionState !== 'COMPLETED' && actionState !== null && actionState !== undefined) {continue;}
        const json = archivedDetails.map((field) => record[field]).find((value) => value !== null && value !== undefined);
        instants.set(`${time} ${action}`, {
          time, action, state: 'completed', completionTime: typeof stateTransitionTime === 'string' ? stateTransitionTime : time,
          fileName: '', legacy: true, archived: { json },
        });
      }
    }
  }
  return [...instants.values()].sort(compareInstants);
}
