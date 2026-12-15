import React from 'react';
import { render, screen, fireEvent } from '@testing-library/react';
import { createDataFrame, dateTime, FieldType, LoadingState, PanelData } from '@grafana/data';
import { locationService } from '@grafana/runtime';
import { firingRules, Results } from '../client';
import { metrics } from '../metrics';
import { rangeCaption } from '../navigation';
import { defaults } from '../queries';
import { QueryStatus } from '../components/QueryStatus';
import { canConfigure } from './ConfigPage';
import { Services } from './Services';

jest.mock('@grafana/runtime', () => ({
  locationService: { push: jest.fn() },
  config: { appSubUrl: '', exploreEnabled: true },
}));
jest.mock('../components/panels', () => ({
  PanelSyncGroup: ({ children }: React.PropsWithChildren) => children,
  TimeSeriesPanel: ({ title }: { title: string }) => <div>{title}</div>,
}));

const settings = { ...defaults, uploadDelay: 0, datasourceUid: 'p', durationField: 'duration_ms' };
const from = dateTime(0);
const to = dateTime(180000);
const range = { from, to, raw: { from, to } };
function panel(...series: PanelData['series']): PanelData {
  return { state: LoadingState.Done, series, timeRange: range };
}
function instant(names: string[], counts: number[]) {
  return panel(
    createDataFrame({
      fields: [
        { type: FieldType.string, name: 'service_name', values: names },
        { type: FieldType.number, name: 'Value #A', values: counts },
      ],
    })
  );
}
function series(label: string, name: string, values: number[], times = [60000, 180000]) {
  return panel(
    createDataFrame({
      fields: [
        { type: FieldType.time, name: 'Time', values: times },
        { type: FieldType.number, name: 'Value', values, labels: { [label]: name } },
      ],
    })
  );
}
function fixture(): Results {
  return {
    timeZone: 'utc',
    range,
    step: 60000,
    fetched: 180000,
    problems: {},
    rules: [{ name: 'Timeouts', service: 'payments', uid: 'rule1' }],
    panels: {
      total: instant(['api', 'payments'], [100, 40]),
      errors: instant(['api', 'payments'], [5, 2]),
      levels: series('level', 'info', [3, 5]),
      trend: series('service_name', 'payments', [2], [60000]),
      latest: instant(['payments'], [1]),
      duration: series('', '', [10, 20]),
    },
  };
}

test('services put firing rules first and filter locally', () => {
  render(<Services settings={settings} result={fixture()} onZoom={jest.fn()} />);
  expect(screen.getByText('1 rule firing')).toBeVisible();
  expect(screen.getByRole('button', { name: 'Review payments' })).toBeVisible();
  expect(screen.getAllByRole('link').map((el) => el.textContent)).toEqual(['payments', 'api']);
  fireEvent.change(screen.getByLabelText('Find service'), { target: { value: 'API' } });
  expect(screen.getByText('api')).toBeVisible();
});

test('service uses instant totals with errors before charts and optional duration', () => {
  render(<Services settings={settings} result={fixture()} service="payments" onZoom={jest.fn()} />);
  expect(screen.getByText('2 error lines · 5.0% of logs')).toBeVisible();
  expect(screen.getByText('Timeouts')).toBeVisible();
  expect(screen.getByText('Firing')).toBeVisible();
  expect(screen.getByText('Latest errors')).toBeVisible();
  expect(screen.getByText('p95 duration · duration_ms')).toBeVisible();
  fireEvent.click(screen.getByRole('button', { name: 'View error logs' }));
  expect(locationService.push).toHaveBeenCalledWith(
    expect.objectContaining({ pathname: '/a/parkana-apm-app/logs', search: expect.stringContaining('level=%40errors') })
  );
});

test.each([panel(), series('', '', [NaN, NaN])])('no duration cell without usable samples', (duration) => {
  const result = fixture();
  result.panels.duration = duration;
  render(<Services settings={settings} result={result} service="payments" onZoom={jest.fn()} />);
  const chart = screen.getByText('Errors as a share of logs');
  expect(chart.parentElement?.childElementCount).toBe(1);
  expect(screen.queryByText(/p95 duration|No duration samples/)).not.toBeInTheDocument();
});

test('missing count buckets are zero, missing ratios and latencies are gaps', () => {
  const result = fixture();
  const { levelSeries, ratio, latency } = metrics(result, settings, 'payments');
  expect(levelSeries[0].fields[1].values).toEqual([3, 0, 5]);
  expect(ratio[0].fields[1].values).toEqual([(2 / 3) * 100, null, 0]);
  expect(latency[0].fields[1].values).toEqual([10, null, 20]);
  delete result.panels.trend;
  delete result.panels.errors;
  const missing = metrics(result, settings, 'payments');
  expect(missing.ratio).toEqual([]);
  expect(missing.rows[0].share).toBeNull();
});

test('admin settings and firing instances', () => {
  expect(canConfigure('Admin')).toBe(true);
  expect(canConfigure('Editor')).toBe(false);
  expect(canConfigure('Viewer')).toBe(false);
  expect(canConfigure('Admin', { 'plugins.app:write': false })).toBe(false);
  expect(
    firingRules(
      [
        {
          rules: [
            { name: 'healthy', state: 'inactive' },
            {
              name: 'failed',
              state: 'firing',
              alerts: [
                { state: 'firing', labels: { job: 'api' } },
                { state: 'pending', labels: { job: 'checkout' } },
              ],
            },
          ],
        },
      ],
      'job'
    )
  ).toEqual([{ service: 'api', name: 'failed' }]);
});

test('loading, cancellation, failed refresh, partial and denied', () => {
  const cancel = jest.fn();
  const retry = jest.fn();
  const props = { retry, cancel, description: 'logs' };
  const { rerender } = render(<QueryStatus {...props} state={{ loading: true }} />);
  fireEvent.click(screen.getByRole('button', { name: 'Cancel' }));
  expect(cancel).toHaveBeenCalled();
  const data = fixture();
  data.problems = { alerts: 'Access denied', trend: 'Timed out' };
  rerender(<QueryStatus {...props} state={{ loading: false, data, error: 'Offline' }} />);
  expect(screen.getByText(/Refresh failed/)).toBeVisible();
  expect(screen.getByText(/Alert status unavailable/)).toBeVisible();
  expect(screen.getByText(/trend · Timed out/)).toBeVisible();
  fireEvent.click(screen.getAllByText('Retry')[0]);
  expect(retry).toHaveBeenCalled();
});

test('empty time range is distinct from failure', () => {
  render(
    <Services settings={settings} result={{ ...fixture(), rules: [], panels: { total: panel() } }} onZoom={jest.fn()} />
  );
  expect(screen.getByText('No lines matched this time range.')).toBeVisible();
});

test('a complete first lookback and absent points during upload delay', () => {
  const result = fixture();
  const start = dateTime(40000);
  result.range = { ...range, from: start };
  result.panels.levels = series('level', 'info', [12, 12], [60000, 120000]);
  result.panels.volume = series('service_name', 'payments', [12], [60000]);
  result.panels.trend = series('service_name', 'payments', [12], [60000]);
  const data = metrics(result, { ...settings, uploadDelay: 1 });
  expect(data.levelSeries[0].fields[1].values).toEqual([12, 12, null]);
  expect(data.rows[0].spark).toEqual([12, null, null]);
});

test('Review preserves reserved characters and unicode in service names', () => {
  const result = fixture();
  const name = 'a/b% #? café 雪';
  result.rules = [{ name: 'Timeout', uid: 'alarm', service: name }];
  render(<Services settings={settings} result={result} onZoom={jest.fn()} />);
  fireEvent.click(screen.getByRole('button', { name: 'Review ' + name }));
  expect(locationService.push).toHaveBeenCalledWith(
    '/a/parkana-apm-app/services/' + encodeURIComponent(name) + '?from=0&to=180000&timezone=utc'
  );
});

test('change compares only complete windows with coverage on both sides', () => {
  const result = fixture();
  const times = [30000, 60000, 90000, 120000, 150000, 180000];
  result.step = 30000;
  result.panels.volume = series('service_name', 'payments', [10, 10, 10, 10, 10, 10], times);
  result.panels.trend = series('service_name', 'payments', [1, 1, 1, 3, 3, 9], times);
  const row = () => metrics(result, { ...settings, uploadDelay: 0.5 }).rows[0];
  expect(row().change).toBe(4);
  result.panels.volume = series('service_name', 'payments', [10, 10, 0, 10, 10, 10], times);
  expect(row().change).toBeNull();
  expect(row().spark[2]).toBeNull();
});
test('firing time belongs to the firing instance', () => {
  const result = fixture();
  result.rules = firingRules(
    [
      {
        rules: [
          {
            name: 'Cart',
            state: 'firing',
            alerts: [
              { state: 'Alerting', activeAt: '1970-01-01T00:01:00Z', labels: { service_name: 'payments' } },
              { state: 'Normal', activeAt: '1970-01-01T00:00:00Z', labels: { service_name: 'api' } },
            ],
          },
        ],
      },
    ],
    'service_name'
  );
  render(<Services settings={settings} result={result} onZoom={jest.fn()} />);
  expect(screen.getAllByText('Firing for 2 min')).toHaveLength(1);
});

test('flat errors on a firing service are distinct from insufficient coverage', () => {
  const result = fixture();
  const times = [30000, 60000, 90000, 120000, 150000, 180000];
  result.step = 30000;
  result.panels.volume = series(
    'service_name',
    'payments',
    times.map(() => 10),
    times
  );
  result.panels.trend = series(
    'service_name',
    'payments',
    times.map(() => 1),
    times
  );
  render(<Services settings={settings} result={result} onZoom={jest.fn()} />);
  expect(screen.getByText('No change')).toBeVisible();
  expect(screen.getByText('No comparison')).toBeVisible();
});

test('caption is compact across midnight and still identifies long ranges', () => {
  const start = dateTime('2026-12-14T23:17:30Z');
  const caption = (end: string) => rangeCaption({ ...range, from: start, to: dateTime(end) }, 'utc');
  expect(caption('2026-12-15T00:17:30Z')).toBe('14 Dec 23:17 to 00:17 UTC');
  expect(caption('2026-12-16T00:17:30Z')).toBe('14 Dec 23:17 to 16 Dec 00:17 UTC');
});
