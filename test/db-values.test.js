import test from 'node:test';
import assert from 'node:assert/strict';
import { integerPercent } from '../server/db-values.js';

test('task and subtask bigint checkpoints convert fractional percentages to validated integers',()=>{
  assert.equal(integerPercent('23.172930482506285'),23);
  assert.equal(integerPercent('15.736313743425596'),15);
  assert.equal(integerPercent(100),100);
  assert.throws(()=>integerPercent('NaN'),RangeError);
  assert.throws(()=>integerPercent(-0.01),RangeError);
  assert.throws(()=>integerPercent(100.01),RangeError);
});
