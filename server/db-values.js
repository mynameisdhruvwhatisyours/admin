export function validatedPercent(value) {
  const number=Number(value??0);
  if(!Number.isFinite(number)||number<0||number>100)throw new RangeError('Task checkpoint percent must be a finite value from 0 through 100.');
  return number;
}

export function integerMilliseconds(value) {
  const number=Number(value);
  if(!Number.isSafeInteger(number)||number<0)throw new RangeError('PostgreSQL bigint millisecond values must be nonnegative safe integers.');
  return number;
}
