import { DataFrame, dateTime, PanelData, TimeRange } from '@grafana/data';
import { execute } from './client';
import { list, quoteLogQL, Settings } from './queries';

export type Fields = Record<string, string>;
export interface Row {
  ns: string;
  ms: number;
  line: string;
  labels: Fields;
  metadata: Fields;
  parsed: Fields;
  categorized: boolean;
}

export function readRow(frame: DataFrame, index: number): Row {
  const value = (name: string) => frame.fields.find((f) => f.name === name)?.values[index];
  const labels: Fields = Object.create(null),
    metadata: Fields = Object.create(null),
    parsed: Fields = Object.create(null);
  const ns = String(value('tsNs') ?? '');
  const types = value('labelTypes');
  const validTime = /^-?\d+$/.test(ns);
  let categorized = !!types && validTime;
  for (const [key, v] of Object.entries(value('labels') ?? {})) {
    switch (types?.[key]) {
      case 'I':
        labels[key] = String(v);
        break;
      case 'S':
        metadata[key] = String(v);
        break;
      case 'P':
        parsed[key] = String(v);
        break;
      default:
        categorized = false;
        labels[key] = String(v);
    }
  }
  const ms = Number(value('Time'));
  return {
    ns: validTime ? ns : String(Math.trunc(ms) || 0) + '000000',
    ms,
    line: String(value('Line') ?? ''),
    labels,
    metadata,
    parsed,
    categorized,
  };
}

export function rows(data: PanelData) {
  return data.series
    .flatMap((frame) => Array.from({ length: frame.length }, (_, i) => readRow(frame, i)))
    .sort(compare);
}

export function compare(a: Row, b: Row) {
  return Number(BigInt(a.ns) - BigInt(b.ns));
}

export function absolute(from: number, to: number): TimeRange {
  const raw = { from: dateTime(from), to: dateTime(to) };
  return { ...raw, raw };
}
export interface Slice {
  from: number;
  to: number;
  direction: 'forward' | 'backward';
}

export type Read = (expr: string, slice: Slice, limit: number) => Promise<Row[]>;
export function reader(settings: Settings, zone: string, signal: AbortSignal): Read {
  return async (expr, { from, to, direction }, maxLines) => {
    const panel = await execute(
      settings.datasourceUid,
      absolute(from, to),
      zone,
      { expr, direction, queryType: 'range', maxLines },
      signal
    );
    return rows(panel).filter((row) => row.ms >= from && row.ms < to);
  };
}

export function fields(line: string): Fields {
  const result: Fields = Object.create(null);
  try {
    const object = JSON.parse(line);
    if (object && !Array.isArray(object) && typeof object === 'object') {
      for (const [key, value] of Object.entries(object)) {
        if (value !== null && typeof value !== 'object') {
          result[key] = String(value);
        }
      }
    }
  } catch {
    const pairs = /(?:^|\s)([^\s="]+)=("(?:[^"\\]|\\.)*"|[^"\s]*)/g;
    for (const [, key, raw] of line.matchAll(pairs)) {
      try {
        result[key] = raw.startsWith('"') ? JSON.parse(raw) : raw;
      } catch {
        /* Ignore a malformed logfmt value. */
      }
    }
  }
  return result;
}

export interface Identifier {
  key: string;
  value: string;
  source: string;
}
export function identifiers(row: Row, keys: string) {
  const hits: Identifier[] = [];
  for (const [source, data] of [
    ['metadata', row.metadata],
    ['stream label', row.labels],
    ['line', fields(row.line)],
    ['parsed', row.parsed],
  ] as const) {
    for (const key of list(keys)) {
      for (const candidate of [key, key + '_extracted']) {
        const value = Object.hasOwn(data, candidate) ? data[candidate] : undefined;
        if (value?.trim() && !/^0+$/.test(value.trim()) && new TextEncoder().encode(value).length <= 256) {
          hits.push({ key, value, source });
        }
      }
    }
  }
  return hits;
}

function canonical(values: Fields) {
  return Object.entries(values).sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
}

export function identity(row: Row) {
  return JSON.stringify([row.ns, canonical(row.labels), canonical(row.metadata), row.line]);
}

export function exactStream(labels: Fields) {
  return (
    '{' +
    canonical(labels)
      .map(([key, v]) => key + '=' + quoteLogQL(v))
      .join(', ') +
    '}'
  );
}

export function contextProblem(row: Row, expr: string) {
  if (
    !row.categorized ||
    !Object.keys(row.labels).length ||
    Object.keys(row.labels).some((k) => !/^[A-Za-z_][A-Za-z0-9_]*$/.test(k))
  ) {
    return 'Context needs exact timestamps and indexed label categories.';
  }
  if (/\|\s*(?:drop|keep|line_format|label_format|unpack)\b/.test(expr)) {
    return 'Context needs the original line and labels. Remove formatting and label transformations.';
  }
  return '';
}
