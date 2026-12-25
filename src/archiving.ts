import { earliestRetained, firstUnseen } from './cleaning.js';
import { parseCleanPlan, SAVEPOINTS_KEY } from './clean-plan.js';
import { requestedDetails } from './commit-metadata.js';
import { completedAction, parseInstantFile } from './instant.js';
import type { StoredInstant } from './instant.js';
import { removeMarkers } from './markers.js';
import { mapParallel } from './parallel.js';
import { ParquetFile, storageSource } from './parquet-read.js';
import { ParquetFileWriter } from './parquet-write.js';
import type { HudiStruct } from './schema.js';
import type { Settings } from './settings.js';
import { joinKey, removeFiles } from './storage.js';
import type { WritableStorage } from './storage.js';
import { encodeUtf8 } from './text.js';
import { historyFields, readHistoryManifest } from './timeline.js';
import type { HistoryFile, Timeline } from './timeline.js';

const historySchema: HudiStruct = {
  type: 'struct', name: 'org.apache.hudi.avro.model.HoodieLSMTimelineInstant', fields: [...historyFields, { name: 'version', type: 'int', nullable: false }],
};

const optional = (name: string, type: unknown): object => ({ name, type: ['null', type], default: null });
const text = { type: 'string', 'avro.java.string': 'String' };
const avroSchema = JSON.stringify({
  type: 'record', name: 'HoodieLSMTimelineInstant', namespace: 'org.apache.hudi.avro.model', fields: [
    optional('instantTime', text), optional('completionTime', text), optional('action', text), optional('metadata', 'bytes'), optional('plan', 'bytes'),
    { name: 'version', type: 'int', default: 1 },
  ],
});

type HistoryRow = readonly [time: string, completionTime: string, action: string, metadata: Uint8Array | null, plan: Uint8Array | null];

function encodeHistory(rows: readonly HistoryRow[]): Uint8Array {
  const writer = new ParquetFileWriter(historySchema, { codec: 'gzip', pageBytes: 1 << 20, dictionary: false, distinct: new Set(), groupRows: 1 << 17 });
  const column = (index: 0 | 1 | 2 | 3 | 4): unknown[] => rows.map((row) => row[index]);
  writer.append([column(0), column(1), column(2), column(3), column(4), rows.map(() => 1)], rows.length);
  return writer.finish([['writer.model.name', 'avro'], ['parquet.avro.schema', avroSchema]]).bytes;
}

const historyName = /^(\d+)_(\d+)_(\d)\.parquet$/u;
const layerOf = (name: string): number => Number(historyName.exec(name)?.[3] ?? 0);

/** The archive of a timeline: files of instants, which are joined into bigger ones now and then. */
class History {
  private constructor(private readonly storage: WritableStorage, private readonly folder: string, private version: number, private files: readonly HistoryFile[]) {}

  static async open(storage: WritableStorage, folder: string, signal?: AbortSignal): Promise<History> {
    const { version, files } = await readHistoryManifest(storage, folder, signal);
    return new History(storage, folder, version, files);
  }

  async add(rows: readonly HistoryRow[]): Promise<void> {
    const [first, last] = [rows[0], rows.at(-1)] as [HistoryRow, HistoryRow];
    const fileName = `${first[0]}_${last[0]}_0.parquet`;
    // Whoever put it there did not come to the point of removing the instants.
    if (this.files.some((file) => file.fileName === fileName)) {return;}
    await this.publish(fileName, encodeHistory(rows), []);
  }

  private async publish(fileName: string, contents: Uint8Array, joined: readonly string[]): Promise<void> {
    const { storage, folder } = this;
    await storage.replace(`${folder}/${fileName}`, contents);
    this.files = [...this.files.filter((file) => !joined.includes(file.fileName)), { fileName, fileLen: contents.length }];
    this.version = Math.max(0, this.version) + 1;
    await storage.replace(`${folder}/manifest_${this.version}`, encodeUtf8(JSON.stringify({ files: this.files }, undefined, 2)));
    await storage.replace(`${folder}/_version_`, encodeUtf8(String(this.version)));
  }

  /** Joins files of one layer into one of the next. */
  async compact(settings: Settings, signal?: AbortSignal): Promise<void> {
    const most = settings.number('hoodie.timeline.compaction.batch.size', 10, 2);
    const maxBytes = settings.number('hoodie.timeline.compaction.target.file.max.bytes', 1000 * (1 << 20), 1);
    let joins = 0;
    for (let layer = 0; layer < 9; layer++) {
      const own = this.files.filter(({ fileName }) => layerOf(fileName) === layer).sort((left, right) => left.fileName < right.fileName ? -1 : 1);
      if (own.length < most) {break;}
      const batch: HistoryFile[] = [];
      let bytes = 0;
      for (const file of own) {
        batch.push(file);
        bytes += file.fileLen;
        if (batch.length >= most) {break;}
        if (bytes <= maxBytes) {continue;}
        if (batch.length > 1) {break;}
        batch.length = 0;
        bytes = 0;
      }
      if (batch.length < 2) {break;}
      const names = batch.map(({ fileName }) => fileName);
      const bounds = names.map((name) => historyName.exec(name) as RegExpExecArray);
      const from = bounds.map(([, start = '']) => start).sort()[0] as string;
      const to = bounds.map(([, , end = '']) => end).sort().at(-1) as string;
      await this.publish(`${from}_${to}_${layer + 1}.parquet`, encodeHistory((await mapParallel(batch, 4, (file) => this.rows(file, signal))).flat()), names);
      joins++;
    }
    await this.clean(settings.number('hoodie.timeline.manifest.retained.versions', 3, 1) + joins, signal);
  }

  private async rows({ fileName, fileLen }: HistoryFile, signal?: AbortSignal): Promise<HistoryRow[]> {
    const file = await ParquetFile.open(storageSource(this.storage, `${this.folder}/${fileName}`, fileLen, signal));
    const rows: HistoryRow[] = [];
    for (const group of file.groups) {
      const columns = await file.readGroup(group, historyFields, signal);
      for (let row = 0; row < group.rows; row++) {rows.push(columns.map((column) => column[row] ?? null) as unknown as HistoryRow);}
    }
    return rows;
  }

  /** Removes older versions of the list of files, and files that only they name. */
  private async clean(kept: number, signal?: AbortSignal): Promise<void> {
    const { storage, folder } = this;
    const names = (await storage.list(folder, signal)).map(({ name }) => name);
    const versions = names.flatMap((name) => /^manifest_(\d+)$/u.exec(name)?.[1] ?? []).map(Number).sort((left, right) => right - left);
    if (versions.length <= kept) {return;}
    const needed = new Set<string>();
    for (const version of versions.slice(0, kept)) {
      const { files } = await readHistoryManifest(storage, folder, signal, version);
      for (const { fileName } of files) {needed.add(fileName);}
    }
    const gone = [...versions.slice(kept).map((version) => `manifest_${version}`), ...names.filter((name) => historyName.test(name) && !needed.has(name))];
    await removeFiles(storage, gone.map((name) => `${folder}/${name}`), signal);
  }
}

/** @internal Which part of a timeline moves to the archive. */
export interface ArchiveLimits {
  readonly min: number;
  readonly max: number;
  /** Only instants before this one. */
  readonly before?: string | undefined;
  readonly exceptions?: ReadonlySet<string>;
}

/** @internal How many commits stay on the timeline. */
export function archiveSize(settings: Settings): { readonly min: number; readonly max: number } {
  const min = settings.number('hoodie.keep.min.commits', 20, 1);
  return { min, max: Math.max(min, settings.number('hoodie.keep.max.commits', Math.max(30, min + 10), 1)) };
}

/** @internal Moves old instants to the archive. Callers hold the table's lock. */
export async function moveToArchive(storage: WritableStorage, timeline: Timeline, settings: Settings, { min, max, before, exceptions }: ArchiveLimits, signal?: AbortSignal): Promise<void> {
  const { commits, config } = timeline;
  if (commits.length <= max) {return;}
  const chosen = commits.filter(({ time }) => (before === undefined || time < before) && exceptions?.has(time) !== true).slice(0, commits.length - min);
  const last = chosen.at(-1);
  if (!last) {return;}
  const others = [...timeline.of('clean', 'completed'), ...timeline.of('rollback', 'completed')].filter(({ time }) => time < last.time);
  const keyOf = ({ time, action }: Pick<StoredInstant, 'time' | 'action'>): string => `${time} ${completedAction(action)}`;
  const wanted = new Map<string, StoredInstant[]>([...chosen, ...others].sort((left, right) => left.time < right.time ? -1 : 1).map((instant) => [keyOf(instant), []]));
  const names = new Map<StoredInstant, string>();
  for (const { name, modifiedAt } of await storage.list(config.timelineFolder, signal)) {
    const instant = parseInstantFile(name, modifiedAt, config.zone);
    if (!instant) {continue;}
    wanted.get(keyOf(instant))?.push(instant);
    names.set(instant, joinKey(config.timelineFolder, name));
  }
  const stages = [...wanted.values()].filter((own) => own.some(({ state }) => state === 'completed'));
  if (stages.length === 0) {return;}
  const read = async (instant: StoredInstant | undefined): Promise<Uint8Array | null> => {
    const bytes = instant && await storage.read(names.get(instant) as string, undefined, signal);
    return bytes && bytes.length > 0 ? bytes : null;
  };
  const rows = await mapParallel(stages, 16, async (own): Promise<HistoryRow> => {
    const [requested, inflight, completed] = (['requested', 'inflight', 'completed'] as const).map((state) => own.find((instant) => instant.state === state));
    const { time, action, completionTime = time } = completed as StoredInstant;
    const started = (requested ?? inflight)?.action;
    const hasPlan = started === 'clean' || started === 'compaction' || started === 'logcompaction' || started === 'clustering' || started === 'replacecommit';
    const takesInflight = started === 'clustering' || started === 'replacecommit';
    return [time, completionTime, action, await read(completed), hasPlan ? (takesInflight ? await read(inflight) : null) ?? await read(requested) : null];
  });
  const history = await History.open(storage, config.archiveFolder, signal);
  await history.add(rows);
  // Readers that see only some of the files gone still take the instants for complete.
  const files = (isDone: boolean): string[] => stages.flat().filter(({ state }) => (state === 'completed') === isDone).map((instant) => names.get(instant) as string);
  await mapParallel(rows, 8, ([time]) => removeMarkers(storage, time));
  await removeFiles(storage, files(false));
  for (const file of files(true)) {await storage.remove(file);}
  await history.compact(settings, signal);
}

/** Commits whose files stay remain on the timeline, however few it should have. */
function tableSize(timeline: Timeline, settings: Settings): { readonly min: number; readonly max: number } {
  const { min, max } = archiveSize(settings);
  const earliest = earliestRetained(timeline, settings);
  const least = earliest ? timeline.commits.filter(({ time }) => time > earliest.time).length + 2 : 0;
  return least > min ? { min: least, max: least + max - min } : { min, max };
}

/** The first commit that replaced file groups whose files may still be there. Readers need it to leave them out. */
async function firstReplacement(timeline: Timeline, signal?: AbortSignal): Promise<string | undefined> {
  const replacing = timeline.instants.filter(({ action }) => action === 'replacecommit' || action === 'clustering');
  const last = timeline.of('clean', 'completed').at(-1);
  if (!last || replacing.length === 0) {return replacing[0]?.time;}
  const plan = parseCleanPlan(timeline.storage, await requestedDetails(timeline, last, signal));
  const earliest = plan?.earliest?.time;
  const [saved] = (plan?.extra.get(SAVEPOINTS_KEY) ?? '').split(',').filter((time) => time !== '').sort();
  const isHeld = earliest !== undefined && saved !== undefined && saved < earliest && replacing.some(({ time }) => time >= saved && time <= earliest);
  const from = isHeld ? saved : earliest ?? last.time;
  return replacing.find(({ time }) => time >= from)?.time;
}

/** What the count of delta commits since the last compaction needs. */
function firstToCount(timeline: Timeline, settings: Settings): string | undefined {
  if (timeline.config.type !== 'merge-on-read') {return undefined;}
  const compaction = timeline.of('commit', 'completed').at(-1);
  const deltas = timeline.of('deltacommit').filter(({ completionTime }) => !compaction || completionTime === undefined || completionTime > compaction.time);
  const most = settings.number('hoodie.compact.inline.max.delta.commits', 5, 1);
  return deltas.length < most ? (compaction ?? deltas[0])?.time : deltas[deltas.length - most]?.time;
}

/**
 * @internal Moves old commits of a table to the archive. `metadata` is the timeline of its metadata table. Callers hold the table's lock.
 */
export async function archiveTable(storage: WritableStorage, timeline: Timeline, metadata: Timeline | undefined, settings: Settings, signal?: AbortSignal): Promise<void> {
  const { min, max } = tableSize(timeline, settings);
  const { commits } = timeline;
  if (commits.length <= max) {return;}
  const bounds = [await firstReplacement(timeline, signal), firstToCount(timeline, settings)];
  const unseen = firstUnseen(timeline);
  if (unseen) {bounds.push((unseen.commit ?? unseen.pending).time);}
  if (metadata) {
    // Readers of the metadata table look up commits that it has not compacted yet.
    const compaction = metadata.of('commit', 'completed').at(-1);
    if (!compaction) {return;}
    bounds.push(commits.find(({ time, completionTime = time }) => completionTime > compaction.time)?.time);
  }
  const saved = timeline.of('savepoint', 'completed').map(({ time }) => time);
  const beyond = settings.flag('hoodie.archive.beyond.savepoint', false);
  if (!beyond) {bounds.push(saved[0]);}
  const before = bounds.filter((time) => time !== undefined).sort()[0];
  await moveToArchive(storage, timeline, settings, { min, max, before, ...(beyond && { exceptions: new Set(saved) }) }, signal);
}

/** @internal Whether the commits on the timeline are more than there should be. */
export function isFull(timeline: Timeline, settings: Settings): boolean {
  return settings.flag('hoodie.archive.automatic', true) && timeline.commits.length > tableSize(timeline, settings).max;
}
