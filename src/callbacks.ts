import { invalid } from './errors.js';

/** @internal Observe a rejected callback promise before reporting the synchronous API error. */
export function requireSynchronous(value: unknown, name: string): void {
  if (value !== null && (typeof value === 'object' || typeof value === 'function') && 'then' in value && typeof value.then === 'function') {
    void Promise.resolve(value).catch(() => {});
    throw invalid(`${name} must be synchronous`);
  }
}

/** @internal Only a boolean can select a row for a read, update or delete. */
export function predicateResult(value: unknown, name = 'where'): boolean {
  if (typeof value === 'boolean') {return value;}
  requireSynchronous(value, name);
  throw invalid(`${name} must return a boolean`);
}
