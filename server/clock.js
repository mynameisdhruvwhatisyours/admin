let testClockReader = null;

export function setTestClockReader(reader) { testClockReader = reader; }

export function clockNowMs() {
  const stored = testClockReader?.();
  if (stored) {
    const value = Date.parse(stored);
    if (Number.isFinite(value)) return value;
  }
  return Date.now();
}

export function clockNow() { return new Date(clockNowMs()).toISOString(); }
