export type ProgressOperation = 'read' | 'write' | 'compact' | 'cluster' | 'clean';

export interface ProgressUpdate {
  readonly operation: ProgressOperation;
  readonly phase: 'planning' | 'reading' | 'writing' | 'removing';
  readonly filesProcessed: number;
  readonly filesTotal?: number;
  readonly rowsProcessed?: number;
}

export type ProgressCallback = (update: ProgressUpdate) => void;
