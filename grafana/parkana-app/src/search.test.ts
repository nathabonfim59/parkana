import { defaults } from './queries';
import { classify, compile, filters, investigate, navigate, remembered } from './search';

const mockPush = jest.fn();
jest.mock('@grafana/runtime', () => ({ locationService: { push: (loc: unknown) => mockPush(loc) } }));

test('URL filters compile literal services, error levels, line content and fields', () => {
  const params = new URLSearchParams({
    service: 'a.b',
    level: '@errors',
    contains: '$__auto',
    key: 'status',
    value: '503',
  });
  params.append('service', '雪 / 50% #?');
  const f = filters(params);
  expect(compile({ ...defaults, errorValues: 'e.1,err' }, f)).toEqual(
    String.raw`{service_name=~"a\\.b|雪 / 50% #\\?", level=~"e\\.1|err"} |= "\x24__auto" | status="503"`
  );
  expect(() => compile(defaults, { ...f, key: 'x | bad' })).toThrow('valid field');
});
test.each([
  ['{job="["} |= "foo[0]"', 'logs'],
  ['{job="x"} | json | k="abc"', 'logs'],
  ['quantile_over_time(0.95, {job="x"}[5m])', 'metric'],
  ['sum by (job) (rate({job="x"}[1m]))', 'metric'],
  ['something else', 'unknown'],
])('classify %s', (expr, kind) => expect(classify(expr)).toBe(kind));
test('anchors and private expressions never enter a URL or browser history state', () => {
  const anchor = {
    ms: 12345,
    ns: '12345000000',
    line: 'secret',
    metadata: { trace_id: 'secret' },
    parsed: {},
    labels: { service_name: 'foo' },
    categorized: true,
  };
  investigate('foo', anchor.ms, 'utc', anchor);
  navigate('logs', new URLSearchParams(), { private: true, expr: '{service_name="foo"} |= "secret"' });
  for (const [location] of mockPush.mock.calls) {
    expect(JSON.stringify(location)).not.toContain('secret');
  }
  expect(remembered(mockPush.mock.calls[0][0].state)?.anchor).toEqual(anchor);
  expect(remembered(mockPush.mock.calls[1][0].state)?.expr).toContain('secret');
});

test('entered LogQL survives link reload unless the encoded query exceeds 6 KB', () => {
  const expr = '{service_name="雪,a"} | json';
  navigate('logs', new URLSearchParams(), { expr });
  const location = mockPush.mock.calls.at(-1)[0];
  expect(filters(new URLSearchParams(location.search)).raw).toBe(expr);
  const long = expr.repeat(300);
  navigate('logs', new URLSearchParams(), { expr: long });
  expect(mockPush.mock.calls.at(-1)[0].search).toBe('raw=long');
});
