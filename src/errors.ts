/** Stable codes carried by every {@link HudiError}. */
export type HudiErrorCode =
  | 'COMMIT_CONFLICT'
  | 'CORRUPT_DATA'
  | 'FILE_ALREADY_EXISTS'
  | 'FILE_NOT_FOUND'
  | 'INTERNAL_ERROR'
  | 'INVALID_ARGUMENT'
  | 'INVALID_OPERATION'
  | 'IO_FAILURE'
  | 'LOCK_TIMEOUT'
  | 'SNAPSHOT_UNAVAILABLE'
  | 'TABLE_ALREADY_EXISTS'
  | 'TABLE_NOT_FOUND'
  | 'UNSUPPORTED_FEATURE';

export class HudiError<Code extends HudiErrorCode = HudiErrorCode> extends Error {
  constructor(readonly code: Code, message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = 'HudiError';
  }
}

/** Another writer changed the same file groups first. Nothing of this write is visible. */
export class HudiCommitConflictError extends HudiError<'COMMIT_CONFLICT'> {
  constructor(message: string, options?: ErrorOptions) {
    super('COMMIT_CONFLICT', message, options);
    this.name = 'HudiCommitConflictError';
  }
}

/** The table uses a part of the Hudi format this package does not handle. */
export class UnsupportedHudiFeatureError extends HudiError<'UNSUPPORTED_FEATURE'> {
  constructor(message: string, options?: ErrorOptions) {
    super('UNSUPPORTED_FEATURE', message, options);
    this.name = 'UnsupportedHudiFeatureError';
  }
}

/** Reads the code of an error, including one thrown by another copy of this package. */
export function getHudiErrorCode(error: unknown): HudiErrorCode | undefined {
  if (error instanceof HudiError) {return error.code;}
  if (error instanceof Error && error.name.includes('Hudi') && 'code' in error && typeof error.code === 'string') {
    return error.code as HudiErrorCode;
  }
  return undefined;
}

/** @internal */
export function corrupt(message: string, cause?: unknown): HudiError<'CORRUPT_DATA'> {
  return new HudiError('CORRUPT_DATA', message, cause === undefined ? undefined : { cause });
}

/** @internal */
export function invalid(message: string, cause?: unknown): HudiError<'INVALID_ARGUMENT'> {
  return new HudiError('INVALID_ARGUMENT', message, cause === undefined ? undefined : { cause });
}

/** @internal */
export function defined<T>(value: T, what = 'value'): NonNullable<T> {
  if (value === undefined || value === null) {throw new HudiError('INTERNAL_ERROR', `Missing ${what}`);}
  return value;
}

/** @internal */
export function hasErrorCode(error: unknown, ...codes: string[]): boolean {
  return error instanceof Error && 'code' in error && typeof error.code === 'string' && codes.includes(error.code);
}
