import { TimeRange } from '@grafana/data';
import { locationService } from '@grafana/runtime';
import { base, timeParams } from './navigation';
import { literalRegex, quoteLogQL, list, Settings } from './queries';
import type { Saved } from './saved';
import type { Timeline } from './timeline';
import { Row } from './rows';

export interface Filters {
  services: string[];
  level: string;
  contains: string;
  key: string;
  value: string;
  raw: string;
}
export function filters(params: URLSearchParams): Filters {
  return {
    services: params.getAll('service').filter(Boolean),
    level: params.get('level') ?? '',
    contains: params.get('contains') ?? '',
    key: params.get('key') ?? '',
    value: params.get('value') ?? '',
    raw: params.get('expr') ?? '',
  };
}
export function compile(s: Settings, f: Filters) {
  if (f.raw) {
    return f.raw.trim();
  }
  const names = f.services.filter(Boolean);
  const matcher =
    names.length === 1
      ? '=' + quoteLogQL(names[0])
      : '=~' + quoteLogQL(names.length ? names.map(literalRegex).join('|') : '.+');
  let expr = '{' + s.serviceLabel + matcher;
  if (f.level === '@errors') {
    expr += ', ' + s.levelLabel + '=~' + quoteLogQL(list(s.errorValues).map(literalRegex).join('|'));
  } else if (f.level) {
    expr += ', ' + s.levelLabel + '=' + quoteLogQL(f.level);
  }
  expr += '}';
  if (f.contains) {
    expr += ' |= ' + quoteLogQL(f.contains);
  }
  if (f.key || f.value) {
    if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(f.key)) {
      throw new Error('Enter a valid field name.');
    }
    expr += ' | ' + f.key + '=' + quoteLogQL(f.value);
  }
  return expr;
}

export function classify(expr: string) {
  const plain = expr.trim().replace(/"(?:[^"\\]|\\.)*"|\x60[^\x60]*\x60/g, '""');
  if (/^\{[^}]+\}\s*(?:$|\||!=|!~|!>)/.test(plain) && !plain.includes('[')) {
    return 'logs';
  }
  if (
    /^(?:(?:sum|avg|min|max|topk|bottomk|count|stddev|stdvar|rate|bytes_rate|vector|label_replace|\w+_over_time)\s*(?:by\s*\([^)]*\)|without\s*\([^)]*\))?\s*\(|\()/.test(
      plain
    )
  ) {
    return 'metric';
  }
  return 'unknown';
}
export function countLogs(expr: string, window: string) {
  const clean = /\|\s*(?:json|logfmt|pattern|regexp|unpack)\b/.test(expr) ? ' | drop __error__' : '';
  return 'sum(count_over_time(' + expr + clean + ' [' + window + ']))';
}

// Keep drawer anchors and imported expressions out of the URL. History carries
// just the lookup key. A refresh can still reconstruct the services and time.
export interface NamedQuery {
  base: string;
  parsed: string;
  fields: Array<{ name: string; numeric: boolean; unit?: string }>;
}
export interface Investigation {
  lineCount?: boolean;
  focus?: string;
  title: string;
  uid: string;
  threshold: number;
  value?: number;
  from: number;
  to: number;
  when: string;
  expr: string;
}
export interface Memory {
  builder?: import('./pages/RegexBuilder').FieldDraft;
  focusRule?: string;
  alert?: Investigation;
  saved?: Saved;
  named?: NamedQuery;
  samples?: Row[];
  view?: {
    source: string;
    timeline: Timeline;
    scroll: number;
    filter: string;
    hideInfo: boolean;
    onlyTrace: boolean;
    selected?: Row;
  };
  anchor?: Row;
  expr?: string;
  private?: boolean;
}
const entries = new Map<string, Memory>();
export function navigate(path: string, search: URLSearchParams, memory?: Memory) {
  let key;
  if (memory?.expr && !memory.private) {
    const shared = new URLSearchParams(search);
    shared.set('expr', memory.expr);
    if (base.length + path.length + shared.toString().length + 2 <= 6144) {
      search = shared;
      memory =
        memory.named || memory.saved || memory.alert || memory.builder
          ? { named: memory.named, saved: memory.saved, alert: memory.alert, builder: memory.builder }
          : undefined;
    }
  }
  if (memory) {
    key = crypto.getRandomValues(new Uint32Array(3)).join('-');
    if (memory.expr) {
      search.set('raw', memory.private ? 'private' : 'long');
    }
    entries.set(key, memory);
    if (entries.size > 30) {
      entries.delete(entries.keys().next().value!);
    }
  }
  locationService.push({ pathname: base + '/' + path, search: search.toString(), state: { parkana: key } });
}
// Only one merged timeline is kept for Back, even after many investigations.
export function saveView(memory: Memory, view: Memory['view']) {
  for (const item of entries.values()) {
    item.view = undefined;
  }
  memory.view = view;
}
export function remembered(state: unknown) {
  return entries.get((state as { parkana: string } | undefined)?.parkana ?? '');
}
export function openLogs(range: TimeRange, zone: string, f: Partial<Filters>) {
  const params = timeParams({ from: range.from, to: range.to }, zone);
  for (const name of f.services ?? []) {
    params.append('service', name);
  }
  if (f.level) {
    params.set('level', f.level);
  }
  navigate('logs', params, f.raw ? { expr: f.raw } : undefined);
}
export function investigate(service: string, ms: number, zone: string, anchor?: Row, services: string[] = []) {
  const params = new URLSearchParams({ at: String(ms), timezone: zone });
  for (const name of new Set([service, ...services])) {
    if (name) {
      params.append('service', name);
    }
  }
  navigate('investigate', params, { anchor });
}

export function startRegex(range: TimeRange, zone: string, row?: Row, service?: string) {
  const params = timeParams({ from: range.from, to: range.to }, zone);
  if (service) {
    params.set('service', service);
  }
  navigate('regex', params, { samples: row ? [row] : [] });
}
