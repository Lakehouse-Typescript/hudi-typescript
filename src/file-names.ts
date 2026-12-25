/** @internal A data file with columnar rows. */
export interface BaseFile {
  readonly kind: 'base';
  readonly name: string;
  /** Path below the table's base path. */
  readonly path: string;
  readonly partition: string;
  readonly fileId: string;
  readonly instant: string;
  readonly extension: string;
  readonly size: number;
}

/** @internal A file of row changes that belongs to a file group. */
export interface LogFile {
  readonly kind: 'log';
  readonly name: string;
  readonly path: string;
  readonly partition: string;
  readonly fileId: string;
  /** The commit that wrote it. In table versions before 8, the instant of the base file it belongs to. */
  readonly instant: string;
  readonly version: number;
  readonly writeToken: string;
  /** Holds change data instead of rows. */
  readonly cdc: boolean;
  readonly size: number;
}

const logPattern = /^\.([^._]+)_([^.]*)\.log\.(\d+)(?:_(\d+-\d+-\d+)(\.cdc)?)?$/u;
const externalSuffix = '_hudiext';
const baseExtensions = new Set(['parquet', 'hfile', 'orc', 'lance']);

/** @internal Reads a file name. Undefined for files that are not data. */
export function parseDataFile(partition: string, name: string, size: number): BaseFile | LogFile | undefined {
  const path = partition === '' ? name : `${partition}/${name}`;
  if (name.startsWith('.')) {
    const match = logPattern.exec(name);
    if (!match) {return undefined;}
    const [, fileId = '', instant = '', version, writeToken = '', cdc] = match;
    return { kind: 'log', name, path, partition, fileId, instant, version: Number(version), writeToken, cdc: cdc !== undefined, size };
  }
  if (name.endsWith(externalSuffix)) {
    // Files that another tool wrote and then added to the table: <name>_<instant>_hudiext
    const own = name.slice(0, -externalSuffix.length);
    const split = own.lastIndexOf('_');
    if (split < 0) {return undefined;}
    const fileId = own.slice(0, split);
    return {
      kind: 'base', name, path: partition === '' ? fileId : `${partition}/${fileId}`, partition, fileId, instant: own.slice(split + 1),
      extension: fileId.slice(fileId.lastIndexOf('.') + 1), size,
    };
  }
  const dot = name.lastIndexOf('.');
  const extension = name.slice(dot + 1);
  if (dot < 0 || !baseExtensions.has(extension)) {return undefined;}
  const parts = name.slice(0, dot).split('_');
  if (parts.length < 3) {return undefined;}
  const [fileId = '', , instant = ''] = parts;
  return { kind: 'base', name, path, partition, fileId, instant: instant.split('.')[0] ?? '', extension, size };
}

/** @internal */
export function baseFileName(fileId: string, writeToken: string, instant: string, extension = 'parquet'): string {
  return `${fileId}_${writeToken}_${instant}.${extension}`;
}

/** @internal */
export function logFileName(fileId: string, instant: string, version: number, writeToken: string): string {
  return `.${fileId}_${instant}.log.${version}_${writeToken}`;
}

function compareText(left: string, right: string): number {
  return left < right ? -1 : left > right ? 1 : 0;
}

/** @internal The order in which the log files of a file group apply. */
export function compareLogFiles(left: LogFile, right: LogFile): number {
  return compareText(left.instant, right.instant) || left.version - right.version
    || compareText(left.writeToken, right.writeToken) || Number(left.cdc) - Number(right.cdc);
}
