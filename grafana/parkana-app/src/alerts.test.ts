import { alertLink, evaluation, measuredValue, metric, ruleTitle, Condition, StoredRule } from './alerts';
import { defaults } from './queries';

jest.mock('@grafana/runtime', () => ({ config: { appSubUrl: '/grafana' } }));
const base = '{service_name="cart"} |= "payment"';
const parsed = base + ' | regexp "(?P<customer>[0-9]+) (?P<duration>[0-9]+)"';
const query = {
  expr: parsed,
  named: {
    base,
    parsed,
    fields: [
      { name: 'customer', numeric: false },
      { name: 'duration', numeric: true },
    ],
  },
};
const condition: Condition = { calculation: 'count', minutes: 5, field: 'duration', split: '' };
test('numeric alert thresholds use the column unit for duration and size fields', () => {
  const measured = (unit: string) =>
    metric(
      { expr: base, named: { base, parsed, fields: [{ name: 'duration', unit, numeric: true }] } },
      { ...condition, calculation: 'max' }
    );
  expect(measured('ms')).toContain('unwrap duration_seconds(duration)');
  expect(measured('ms')).toMatch(/by \(\) \* 1000$/);
  expect(measured('MiB')).toContain('unwrap bytes(duration)');
  expect(measured('MiB')).toMatch(/by \(\) \/ 1048576$/);
});
const u = parsed + ' | drop __error__ | unwrap duration | __error__="" [5m]';
const settings = { ...defaults, datasourceUid: 'parkana' };
test.each([
  ['count', 'sum(count_over_time(' + base + ' [5m]))'],
  ['distinct', 'count (sum by (duration) (count_over_time(' + parsed + ' | drop __error__ [5m])))'],
  ['sum', 'sum (sum_over_time(' + u + '))'],
  ['avg', 'avg_over_time(' + u + ') by ()'],
  ['max', 'max_over_time(' + u + ') by ()'],
  ['min', 'min_over_time(' + u + ') by ()'],
  ['p95', 'quantile_over_time(0.95, ' + u + ') by ()'],
] as const)('build %s using only the required stages', (calculation, expected) => {
  expect(metric(query, { ...condition, calculation })).toBe(expected);
});
test('optional split fields are required and bounded by topk', () => {
  const result = metric(query, { ...condition, calculation: 'sum', split: 'customer' });
  expect(result).toBe(
    'topk(100, sum by (customer) (sum_over_time(' +
      parsed +
      ' | drop __error__ | customer!="" | unwrap duration | __error__="" [5m])))'
  );
  expect(() => metric(query, { ...condition, split: 'bad.name' })).toThrow();
});
test('metric passes through, very long handoffs only allow copy', () => {
  const expr = 'sum(count_over_time(' + base + '[5m]))';
  expect(metric({ expr }, condition)).toBe(expr);
  expect(
    alertLink(settings, { expr: base + ' |= "' + '雪'.repeat(1500) + '"' }, condition, 5, 'title')
  ).toBeUndefined();
});
test('preserve offset, threshold and exact group in the evaluated window, detect native changes', () => {
  const link = alertLink(settings, query, { ...condition, split: 'customer' }, 10, 'title')!;
  const form = JSON.parse(new URL(link, 'https://example.org').searchParams.get('defaults')!);
  const [a, b] = form.queries;
  expect(a.relativeTimeRange).toEqual({ from: 1020, to: 720 });
  expect(a.model.queryType).toBe('instant');
  expect(b.model.conditions[0].evaluator.params).toEqual([10]);
  expect(form.annotations[1].key).toBe('__parkana_context__');
  const rule: StoredRule = {
    annotations: { __parkana_context__: form.annotations[1].value },
    grafana_alert: { condition: 'B', data: form.queries },
  };
  const when = '2026-10-01T00:30:00Z';
  expect(evaluation(rule, 'parkana', when, { customer: '12' })).toEqual({
    expr: parsed + ' | customer="12"',
    from: Date.parse(when) - 1020000,
    to: Date.parse(when) - 720000,
    threshold: 10,
  });
  expect(evaluation(rule, 'parkana', when, {})).toBeUndefined();
  a.model.expr = 'changed';
  expect(evaluation(rule, 'parkana', when, { customer: '12' })).toBeUndefined();
});
test('instance displays the measured query value, not the binary threshold', () => {
  const item = {
    labels: { customer: '12' },
    generatorURL: 'https://example.org/alerting/grafana/abc/view',
    annotations: { __values__: '{"A":447,"B":1}' },
  };
  expect(measuredValue([item], 'abc', item.labels)).toBe(447);
  expect(measuredValue([item], 'abc', { customer: '123' })).toBeUndefined();
});

test('condition names include field, threshold and window', () => {
  expect(ruleTitle(query, { ...condition, calculation: 'max' }, '400')).toBe(
    'Parkana: highest duration above 400 in 5 minutes'
  );
});
