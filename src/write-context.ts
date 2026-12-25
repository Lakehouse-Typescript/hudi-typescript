import type { HudiLockProvider } from './locks.js';
import type { RowMerge } from './scan.js';
import type { HudiStorage } from './storage.js';

/** @internal What a table object takes along for its writes. */
export interface WriterOptions {
  /** The caller's own `hoodie.*` settings. */
  readonly given: ReadonlyMap<string, string>;
  readonly lock?: HudiLockProvider | undefined;
}

/** @internal */
export interface WriteContext extends WriterOptions {
  readonly storage: HudiStorage;
  readonly merge: RowMerge | undefined;
  readonly signal?: AbortSignal | undefined;
}
