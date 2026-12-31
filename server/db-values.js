export function integerPercent(value) {
  const number=Number(value??0);
  if(!Number.isFinite(number)||number<0||number>100)throw new RangeError('Task checkpoint percent must be a finite value from 0 through 100.');
  return Math.floor(number);
}
