import type { HudiLockProvider } from './locks.js';
import type { ProgressCallback } from './progress.js';
import type { RowMerge } from './scan.js';
import type { HudiStorage } from './storage.js';
import type { Timeline } from './timeline.js';

/** @internal What a table object takes along for its writes. */
export interface WriterOptions {
  /** The caller's own `hoodie.*` settings. */
  readonly given: ReadonlyMap<string, string>;
  readonly lock?: HudiLockProvider | undefined;
  /** Whoever opened the table says that no key is there twice, so that indexes can stand in for a look at the files. */
  readonly uniqueKeys?: boolean | undefined;
}

/** @internal A table right after a commit. */
export interface Published {
  /** What the commit was made with. */
  readonly context: WriteContext;
  readonly timeline: Timeline;
  /** The timeline of the metadata table. */
  readonly metadata: Timeline | undefined;
}

/** @internal */
export interface WriteContext extends WriterOptions {
  readonly storage: HudiStorage;
  readonly merge: RowMerge | undefined;
  readonly signal?: AbortSignal | undefined;
  readonly onProgress?: ProgressCallback | undefined;
  readonly onPublished?: ((state: Published) => void) | undefined;
}
