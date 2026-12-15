// All alert calculations consume seconds or bytes from LogQL's unwrap.
const seconds = { ns: 1e-9, us: 1e-6, µs: 1e-6, ms: 1e-3, s: 1, m: 60, h: 3600 };
const bytes = { B: 1, KB: 1e3, MB: 1e6, GB: 1e9, TB: 1e12, KiB: 1024, MiB: 1024 ** 2, GiB: 1024 ** 3, TiB: 1024 ** 4 };
const scales: Record<string, number> = { ...seconds, ...bytes };
export function unitType(unit: string) {
  if (Object.hasOwn(seconds, unit)) {
    return 'duration';
  }
  if (Object.hasOwn(bytes, unit)) {
    return 'bytes';
  }
  return undefined;
}
export function scale(unit: string) {
  return scales[unit];
}
export function unitOf(value: string) {
  return value.match(/^\d+(?:\.\d+)? ?([a-zA-Zµ]+)$/)?.[1] ?? '';
}
export function commonUnit(units: string[]) {
  const counts = new Map<string, number>();
  for (const u of units) {
    counts.set(u, (counts.get(u) ?? 0) + 1);
  }
  return [...counts].sort((a, b) => b[1] - a[1])[0]?.[0];
}
export function displayValue(value: string, unit?: string) {
  if (!unit) {
    return value;
  }
  const found = unitOf(value);
  if (!unitType(unit) || unitType(found) !== unitType(unit)) {
    return value;
  }
  const base = Number.parseFloat(value) * scale(found);
  const n = unitType(unit) === 'bytes' ? Math.floor(base) : Math.floor(base * 1e9 + 1e-6) / 1e9;
  return Number((n / scale(unit)).toPrecision(12)) + ' ' + unit;
}
