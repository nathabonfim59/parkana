import { reason } from './client';
import { quoteLogQL, Settings } from './queries';
import { compare, exactStream, Identifier, identifiers, identity, Read, Row, Slice } from './rows';

export interface Related {
  rows: Row[];
  warnings: string[];
  expressions: string[];
}

export function similarText(line: string) {
  return line
    .split(/\b(?:[0-9a-f]{8}-[0-9a-f-]{27,}|[0-9a-f]{6,})\b|\d+/i)
    .map((text) => text.trim())
    .filter((text) => new TextEncoder().encode(text).length >= 4)
    .sort((a, b) => b.length - a.length)
    .slice(0, 4);
}

export async function relatedByID(
  read: Read,
  s: Settings,
  id: Identifier,
  ms: number,
  windowMs = 300000
): Promise<Related> {
  const all = '{' + s.serviceLabel + '=~".+"}';
  const quoted = quoteLogQL(id.value);
  const expressions = [all + ' |= ' + quoted];
  if (/^[A-Za-z_][A-Za-z0-9_]*$/.test(id.key)) {
    expressions.unshift(all + ' | ' + id.key + '=' + quoted);
  }
  const range: Slice = { from: ms - windowMs, to: ms + windowMs, direction: 'backward' };
  const results = await Promise.allSettled(expressions.map((q) => read(q, range, 200)));
  const warnings: string[] = [];
  const seen = new Map<string, Row>();
  for (const result of results) {
    if (result.status === 'rejected') {
      warnings.push('Search incomplete. ' + reason(result.reason));
      continue;
    }
    if (result.value.length >= 200) {
      warnings.push('Search capped at 200 candidates. Other matches may exist.');
    }
    for (const row of result.value) {
      if (identifiers(row, id.key).some((hit) => hit.value === id.value)) {
        seen.set(identity(row), row);
      }
    }
  }
  const ordered = Array.from(seen.values()).sort(compare);
  if (ordered.length > 200) {
    warnings.push('Showing the newest 200 matches.');
  }
  return { rows: ordered.slice(-200), warnings: [...new Set(warnings)], expressions };
}

export async function context(read: Read, anchor: Row): Promise<Related> {
  const expr = exactStream(anchor.labels);
  // Both sides include the anchor millisecond. Take ties from one side once,
  // preserving distinct neighbours even at exactly the same microsecond.
  const slices: Slice[] = [
    { from: anchor.ms - 300000, to: anchor.ms + 1, direction: 'backward' },
    { from: anchor.ms, to: anchor.ms + 300001, direction: 'forward' },
  ];
  const results = await Promise.allSettled(slices.map((slice) => read(expr, slice, 100)));
  const warnings: string[] = [];
  const candidates = new Map<string, Row[]>();
  results.forEach((result, index) => {
    const side = index ? 'After' : 'Before';
    if (result.status === 'rejected') {
      warnings.push(side + ' unavailable. ' + reason(result.reason));
      return;
    }
    const exact = result.value.filter((row) => exactStream(row.labels) === expr);
    if (result.value.length >= 100) {
      warnings.push(
        side +
          ' scan reached 100 lines.' +
          (exact.length < 100 ? ' Other streams with extra labels used part of the limit.' : '')
      );
    }
    // The padded millisecond appears in both reads. Preserve multiplicity
    // within a single side while merging that overlap only once.
    const occurrences = new Map<string, number>();
    for (const row of exact) {
      const key = identity(row);
      const n = (occurrences.get(key) ?? 0) + 1;
      occurrences.set(key, n);
      const copies = candidates.get(key) ?? [];
      if (n > copies.length) {
        copies.push(row);
      }
      candidates.set(key, copies);
    }
  });
  candidates.get(identity(anchor))?.pop();
  const ordered = Array.from(candidates.values()).flat().sort(compare);
  const before = ordered.filter((row) => compare(row, anchor) < 0);
  const after = ordered.filter((row) => compare(row, anchor) >= 0);
  if (before.length > 25 || after.length > 25) {
    warnings.push('Showing up to 25 neighbours on each side.');
  }
  return { rows: [...before.slice(-25), ...after.slice(0, 25)], warnings, expressions: [expr] };
}

export async function similar(read: Read, anchor: Row, s: Settings): Promise<Related> {
  const words = similarText(anchor.line);
  if (!words.length) {
    return { rows: [], warnings: ['No shared text of at least four bytes.'], expressions: [] };
  }
  const svc = anchor.labels[s.serviceLabel];
  const expr =
    '{' +
    s.serviceLabel +
    (svc ? '=' + quoteLogQL(svc) : '=~".+"') +
    '}' +
    words.map((text) => ' |= ' + quoteLogQL(text)).join('');
  const matches = await read(expr, { from: anchor.ms - 1800000, to: anchor.ms + 1800000, direction: 'backward' }, 40);
  return {
    rows: matches.filter((row) => identity(row) !== identity(anchor)),
    warnings: matches.length >= 40 ? ['Showing the newest 40 candidates.'] : [],
    expressions: [expr],
  };
}
