import { compileDecoder } from './avro-binary.js';
import { corrupt, HudiError } from './errors.js';
import { completedAction, isAction, parseInstantFile } from './instant.js';
import type { InstantAction, StoredInstant } from './instant.js';
import { blockSchema, decodeAvroRows, readLogBlocks } from './log-format.js';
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

function compareText(left: string, right: string): number {
  return left < right ? -1 : left > right ? 1 : 0;
}

function compareInstants(left: StoredInstant, right: StoredInstant): number {
  return compareText(left.time, right.time) || compareText(completedAction(left.action), completedAction(right.action))
    || stateOrder[left.state] - stateOrder[right.state];
}

/** @internal The table's actions, oldest first, each in its latest state. */
export class Timeline {
  readonly instants: readonly StoredInstant[];
  private readonly completionTimes = new Map<string, string>();
  private readonly times = new Set<string>();
  /** Everything before it was archived, so it is complete. */
  readonly start: string;
  private archive: Promise<readonly StoredInstant[]> | undefined;

  constructor(
    readonly storage: HudiStorage, readonly config: TableConfig, stored: Iterable<StoredInstant>,
    private readonly loadArchive: () => Promise<readonly StoredInstant[]> = async () => [],
  ) {
    const latest = new Map<string, StoredInstant>();
    for (const instant of stored) {
      const key = `${instant.time} ${completedAction(instant.action)}`;
      const other = latest.get(key);
      if (!other || stateOrder[other.state] <= stateOrder[instant.state]) {latest.set(key, instant);}
    }
    this.instants = [...latest.values()].sort(compareInstants);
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
    return new Timeline(this.storage, this.config, [...this.instants, instant], this.loadArchive);
  }

  /** The timeline as if some instants had never been there. */
  without(times: ReadonlySet<string>): Timeline {
    return new Timeline(this.storage, this.config, this.instants.filter(({ time }) => !times.has(time)), this.loadArchive);
  }

  /** Commits and services that change data files, pending ones included. */
  get writes(): StoredInstant[] {
    return this.instants.filter(({ action }) => writeActions.has(action));
  }

  /** Completed commits, oldest first. */
  get commits(): StoredInstant[] {
    return this.instants.filter(isCommit);
  }

  /** Completed commits up to an instant, newest first. Goes on in the archive. */
  async *commitsBack(until: string | undefined): AsyncGenerator<StoredInstant> {
    const own = this.commits.filter(({ time }) => until === undefined || time <= until).reverse();
    yield* own.filter(({ time }) => time >= this.start);
    if (this.instants.length === 0) {return;}
    const older = new Map([...await this.archived(), ...own].filter((instant) => isCommit(instant) && instant.time < this.start && (until === undefined || instant.time <= until))
      .map((instant) => [instant.time, instant]));
    yield* [...older.values()].sort(compareInstants).reverse();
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

  /** Looks archived instants up so that {@link completionTime} knows them. */
  async loadCompletionTimes(times: Iterable<string>): Promise<void> {
    const first = this.instants[0]?.time ?? '';
    const missing = [...times].filter((time) => time < first && !this.completionTimes.has(time));
    if (missing.length === 0) {return;}
    for (const { time, completionTime } of await this.archived()) {
      if (!this.completionTimes.has(time)) {this.completionTimes.set(time, completionTime ?? time);}
    }
    for (const time of missing) {
      if (!this.completionTimes.has(time)) {this.completionTimes.set(time, time);}
    }
  }

  /** Completed instants that moved to the archive, oldest first. */
  archived(): Promise<readonly StoredInstant[]> {
    this.archive ??= this.loadArchive().catch((error: unknown) => {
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
  for (const { name, directory, modifiedAt } of await storage.list(folder, signal)) {
    if (directory) {continue;}
    const instant = parseInstantFile(name, modifiedAt, config.zone);
    if (instant) {instants.push(instant);}
  }
  return new Timeline(storage, config, instants, () => config.layout >= 2
    ? loadHistory(storage, config.archiveFolder, signal)
    : loadArchivedLog(storage, config.archiveFolder, signal));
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
  const loaded = await Promise.all(files.map(async ({ fileName, fileLen }) => {
    const key = `${folder}/${fileName}`;
    const size = fileLen || (await storage.stat(key, signal))?.size || 0;
    const file = await ParquetFile.open(storageSource(storage, key, size, signal));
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
  }));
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
