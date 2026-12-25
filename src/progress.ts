export type ProgressOperation = 'read' | 'write' | 'compact' | 'cluster' | 'clean' | 'archive' | 'restore' | 'index';

export interface ProgressUpdate {
  readonly operation: ProgressOperation;
  /** `failed` is for upkeep after a commit: the commit itself is there, and the next one tries again. */
  readonly phase: 'planning' | 'reading' | 'writing' | 'removing' | 'failed';
  readonly filesProcessed: number;
  readonly filesTotal?: number;
  readonly rowsProcessed?: number;
  readonly error?: unknown;
}

export type ProgressCallback = (update: ProgressUpdate) => void;
