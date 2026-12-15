import { config } from '@grafana/runtime';
import { Settings, quoteLogQL } from './queries';
import { classify, countLogs } from './search';
import { QueryDefinition } from './saved';
import { scale, unitType } from './regex/units';

export const calculations = {
  count: 'Line count',
  distinct: 'Different values',
  sum: 'Sum',
  avg: 'Average',
  max: 'Highest',
  min: 'Lowest',
  p95: '95th percentile',
};
export interface Condition {
  calculation: keyof typeof calculations;
  field: string;
  split: string;
  minutes: number;
}
export function metric(q: QueryDefinition, c: Condition) {
  const type = classify(q.expr);
  if (type === 'unknown') {
    throw new Error('Open the query in Explore to inspect it.');
  }
  if (type === 'metric') {
    return q.expr;
  }
  const { field, split, calculation, minutes } = c;
  const w = minutes + 'm';
  if (!split && calculation === 'count') {
    return countLogs(q.named?.base ?? q.expr, w);
  }
  const fields = q.named?.fields ?? [];
  for (const key of [split, calculation === 'count' ? '' : field]) {
    if (key && (!/^[a-zA-Z_][a-zA-Z0-9_]*$/.test(key) || !fields.some((f) => f.name === key))) {
      throw new Error('Select a named field.');
    }
  }
  if (!q.named || (!field && calculation !== 'count')) {
    throw new Error('Select a named field.');
  }
  const p = q.named.parsed + ' | drop __error__' + (split ? ' | ' + split + '!=""' : '');
  const group = 'by (' + split + ')';
  const unit = fields.find((f) => f.name === field)?.unit;
  const kind = unit && unitType(unit);
  const operand = kind ? (kind === 'duration' ? 'duration_seconds' : 'bytes') + '(' + field + ')' : field;
  const u = p + ' | unwrap ' + operand + ' | __error__="" [' + w + ']';
  const range = 'count_over_time(' + p + ' [' + w + '])';
  let expr: string;
  switch (calculation) {
    case 'count':
      expr = 'sum ' + group + ' (' + range + ')';
      break;
    case 'distinct':
      expr =
        'count ' +
        (split ? group + ' ' : '') +
        '(sum by (' +
        [...new Set([split, field].filter(Boolean))].join(', ') +
        ') (' +
        range +
        '))';
      break;
    case 'sum':
      expr = 'sum ' + (split ? group + ' ' : '') + '(sum_over_time(' + u + '))';
      break;
    case 'p95':
      expr = 'quantile_over_time(0.95, ' + u + ') ' + group;
      break;
    default:
      expr = calculation + '_over_time(' + u + ') ' + group;
  }
  if (unit && kind && calculation !== 'count' && calculation !== 'distinct' && scale(unit) !== 1) {
    expr += scale(unit) < 1 ? ' * ' + Math.round(1 / scale(unit)) : ' / ' + scale(unit);
  }
  return split ? 'topk(100, ' + expr + ')' : expr;
}

export function ruleTitle(q: QueryDefinition, c: Condition, threshold: string) {
  const services = q.filters?.services;
  const prefix = services?.length ? services.join(', ') : 'Parkana';
  const measure =
    classify(q.expr) === 'metric'
      ? 'query value'
      : c.calculation === 'count'
        ? 'line count'
        : calculations[c.calculation].toLowerCase() + ' ' + c.field;
  return (
    prefix +
    ': ' +
    measure +
    (c.split ? ' by ' + c.split : '') +
    ' above ' +
    threshold +
    ' in ' +
    c.minutes +
    (c.minutes === 1 ? ' minute' : ' minutes')
  );
}

interface Context {
  line: string;
  split: string;
  minutes: number;
  delay: number;
  threshold: number;
  metric: string;
}
export function alertLink(s: Settings, q: QueryDefinition, c: Condition, threshold: number, title: string) {
  const expr = metric(q, c);
  const delay = Math.round(s.uploadDelay * 60);
  const service = q.filters?.services.length === 1 ? q.filters.services[0] : '';
  const context: Context = {
    line: c.split || c.calculation !== 'count' ? (q.named?.parsed ?? q.expr) : (q.named?.base ?? q.expr),
    split: c.split,
    minutes: c.minutes,
    delay,
    threshold,
    metric: expr,
  };
  const labels = [{ key: 'parkana_apm', value: 'true' }];
  if (service && s.serviceLabel !== c.split) {
    labels.push({ key: s.serviceLabel, value: service });
  }
  const defaults = {
    name: title,
    condition: 'B',
    evaluateFor: '0s',
    evaluateEvery: '1m',
    noDataState: 'OK',
    execErrState: 'Error',
    editorSettings: { simplifiedQueryEditor: false, simplifiedNotificationEditor: true },
    folder: s.folderUid ? { uid: s.folderUid, kind: 'folder' } : undefined,
    labels,
    annotations: [
      { key: 'summary', value: title },
      { key: '__parkana_context__', value: JSON.stringify(context) },
    ],
    queries: [
      {
        refId: 'A',
        queryType: 'instant',
        relativeTimeRange: { from: c.minutes * 60 + delay, to: delay },
        datasourceUid: s.datasourceUid,
        model: {
          refId: 'A',
          datasource: { uid: s.datasourceUid, type: 'loki' },
          expr,
          editorMode: 'code',
          queryType: 'instant',
          instant: true,
          intervalMs: 1000,
          maxDataPoints: 43200,
        },
      },
      {
        refId: 'B',
        queryType: '',
        relativeTimeRange: { from: 0, to: 0 },
        datasourceUid: '__expr__',
        model: {
          refId: 'B',
          datasource: { uid: '__expr__', type: '__expr__' },
          type: 'threshold',
          expression: 'A',
          conditions: [
            {
              evaluator: { params: [threshold], type: 'gt' },
              operator: { type: 'and' },
              query: { params: ['B'] },
              reducer: { params: [], type: 'last' },
              type: 'query',
            },
          ],
        },
      },
    ],
  };
  const path = config.appSubUrl + '/alerting/new?' + new URLSearchParams({ defaults: JSON.stringify(defaults) });
  return path.length <= 6144 ? path : undefined;
}

export interface StoredRule {
  annotations?: Record<string, string>;
  grafana_alert: {
    condition: string;
    data: Array<{
      refId: string;
      datasourceUid: string;
      relativeTimeRange: { from: number; to: number };
      model: {
        expr?: string;
        expression?: string;
        queryType?: string;
        conditions?: Array<{ evaluator: { type: string; params: number[] } }>;
      };
    }>;
  };
}
export function evaluation(rule: StoredRule, uid: string, when: string, labels: Record<string, string>) {
  const raw = rule.annotations?.__parkana_context__;
  if (!raw) {
    return;
  }
  const context: Context = JSON.parse(raw);
  const { line, split, minutes, delay, threshold, metric: expected } = context;
  const { data, condition } = rule.grafana_alert;
  const a = data.find((x) => x.refId === 'A'),
    b = data.find((x) => x.refId === condition);
  const evaluator = b?.model.conditions?.[0]?.evaluator;
  if (
    !a ||
    a.datasourceUid !== uid ||
    a.model.expr !== expected ||
    a.model.queryType !== 'instant' ||
    a.relativeTimeRange.to !== delay ||
    a.relativeTimeRange.from !== minutes * 60 + delay ||
    b?.model.expression !== 'A' ||
    evaluator?.type !== 'gt' ||
    evaluator.params[0] !== threshold ||
    classify(line) !== 'logs' ||
    !Number.isFinite(Date.parse(when)) ||
    (split && (!Object.hasOwn(labels, split) || !/^[A-Za-z_][A-Za-z0-9_]*$/.test(split)))
  ) {
    return;
  }
  const end = Date.parse(when) - 1000 * delay;
  return {
    expr: line + (split ? ' | ' + split + '=' + quoteLogQL(labels[split]) : ''),
    from: end - 60000 * minutes,
    to: end,
    threshold,
  };
}

export interface Notification {
  labels: Record<string, string>;
  annotations: Record<string, string>;
  generatorURL?: string;
}
export function measuredValue(active: Notification[], uid: string, labels: Record<string, string>) {
  const matches = active.filter(
    (a) => a.generatorURL?.includes('/' + uid + '/') && Object.entries(labels).every(([k, v]) => a.labels[k] === v)
  );
  if (matches.length !== 1) {
    return;
  }
  try {
    const values = JSON.parse(matches[0].annotations.__values__);
    return typeof values.A === 'number' ? values.A : undefined;
  } catch {
    return;
  }
}
