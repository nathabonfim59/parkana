import { defaults, logsPerMinute, queries, quoteLogQL, validate } from './queries';
import { serviceLink } from './extensions';
import { bounds, parseRange, timeParams } from './navigation';

const settings = { ...defaults, datasourceUid: 'parkana' };

test('quote every literal including macros, control characters and unicode', () => {
  expect(quoteLogQL('"\\\n' + String.fromCharCode(96) + '雪$__auto')).toBe(
    '"\\\"\\\\\\n' + String.fromCharCode(96) + '雪\\x24__auto"'
  );
});

test.each(['', '9a', 'a-b', 'level="oops"', 'a\nb'])('rejects unsafe identifiers %j', (serviceLabel) => {
  expect(validate({ ...settings, serviceLabel })).toBeTruthy();
  expect(() => queries({ ...settings, serviceLabel }, 1000)).toThrow();
});

test('totals use the entire instant window and series use Grafana step', () => {
  const q = queries({ ...settings, errorValues: 'e.rr, f+|atal' }, 123456);
  expect(q.errors).toEqual({
    queryType: 'instant',
    expr: 'sum by (service_name) (count_over_time({service_name=~".+", level=~"e\\\\.rr|f\\\\+\\\\|atal"}[123456ms]))',
  });
  expect(q.levels.expr).toContain('[$__auto]');
  expect(q.latest).toBeUndefined();
  expect(logsPerMinute(120, 60000)).toBe(120);
  expect(logsPerMinute(30, 15000)).toBe(120);
});

test('service selectors and ungrouped duration quantile', () => {
  const q = queries(
    { ...settings, durationField: 'elapsed', parser: 'logfmt', converter: 'duration_seconds' },
    60000,
    'pay"$name'
  );
  expect(q.latest.expr).toContain('service_name="pay\\"\\x24name"');
  expect(q.duration.expr).toContain(
    '| logfmt | drop __error__ | unwrap duration_seconds(elapsed) | __error__="" [$__auto]) by ()'
  );
  expect(queries(settings, 60000, 'a').duration).toBeUndefined();
});

test('Explore passes only one exact service and configured source, never the line', () => {
  const target = { datasource: { uid: 'parkana' }, expr: '{env="test",service_name="hello world"} |= "secret"' };
  const context = { targets: [target], timeRange: { from: 'now-1h', to: 'now' }, timeZone: 'utc' };
  expect(serviceLink(context, settings)?.path).toBe(
    '/a/parkana-apm-app/services/hello%20world?from=now-1h&to=now&timezone=utc&ds=parkana'
  );
  expect(serviceLink(context, { ...settings, datasourceUid: 'other' })).toBeUndefined();
  expect(serviceLink({ ...context, targets: [target, target] }, settings)).toBeUndefined();
  for (const expr of ['{service_name=~"foo"}', '{service_name="$foo"}', '{x="service_name"}', '{}']) {
    expect(serviceLink({ ...context, targets: [{ ...target, expr }] }, settings)).toBeUndefined();
  }
});

test('absolute zoom and URL use the selected zone even in a different browser zone', () => {
  const start = Date.UTC(2026, 11, 14, 7, 23, 0);
  const params = new URLSearchParams({ from: String(start), to: String(start + 60000), timezone: 'utc' });
  const range = parseRange(params, 'utc');
  expect(new Date(start).getHours()).toBe(4);
  expect(bounds(range, 'utc')).toBe('2026-12-14 07:23:00 to 07:24:00 UTC');
  expect(bounds(range, 'America/Sao_Paulo')).toBe('2026-12-14 04:23:00 to 04:24:00 America/Sao_Paulo');
  expect(timeParams(range.raw, 'utc').toString()).toBe(params.toString());
  expect(() => parseRange(new URLSearchParams('from=1234&to=1'), 'utc')).toThrow();
});
