import { HudiError } from './errors.js';

export {
  HudiError, HudiCommitConflictError, UnsupportedHudiFeatureError, getHudiErrorCode,
  type HudiErrorCode,
} from './errors.js';

/** Match HudiError and optionally narrow its code. */
export function isHudiError<Code extends HudiError['code']>(
  error: unknown, code: Code, ...others: Code[]
): error is HudiError & { readonly code: Code };
export function isHudiError(
  error: unknown, ...codes: HudiError['code'][]
): error is HudiError;
export function isHudiError(
  error: unknown, ...codes: HudiError['code'][]
): error is HudiError {
  return error instanceof HudiError &&
    (codes.length === 0 || codes.includes(error.code));
}
