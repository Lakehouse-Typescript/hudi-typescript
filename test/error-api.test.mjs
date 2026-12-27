import assert from 'node:assert/strict';
import { test } from 'node:test';
import { HudiError, isHudiError } from 'hudi-typescript/errors';

test('HudiError matches by class and code', () => {
  const error = new HudiError('COMMIT_CONFLICT', 'Concurrent write');
  assert.equal(isHudiError(error, 'other'), false);
  assert.equal(isHudiError(error, 'other', 'COMMIT_CONFLICT'), true);
  assert.ok(isHudiError(error, 'COMMIT_CONFLICT'));
  assert.ok(isHudiError(error));
  assert.equal(isHudiError({ code: 'COMMIT_CONFLICT' }), false);
  assert.equal(isHudiError(null), false);
});
