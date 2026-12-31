import test from 'node:test';
import assert from 'node:assert/strict';
import { integerMilliseconds, validatedPercent } from '../server/db-values.js';

test('observed fractional task and subtask checkpoints stay precise in floating-point progress columns',()=>{
  for(const value of ['23.172930482506285','23.163871102980398','15.736313743425596','15.730099474045295'])assert.equal(validatedPercent(value),Number(value));
  assert.equal(validatedPercent(100),100);
  assert.throws(()=>validatedPercent('NaN'),RangeError);
  assert.throws(()=>validatedPercent(-0.01),RangeError);
  assert.throws(()=>validatedPercent(100.01),RangeError);
});

test('bigint schedule durations reject accidental fractional millisecond writes',()=>{
  assert.equal(integerMilliseconds(23_172_930),23_172_930);
  assert.throws(()=>integerMilliseconds(23.172930482506285),RangeError);
  assert.throws(()=>integerMilliseconds(Number.MAX_SAFE_INTEGER+1),RangeError);
});
