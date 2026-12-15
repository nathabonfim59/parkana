import { of } from 'rxjs';
import { defaults } from './queries';
import { Row, Slice } from './rows';
import { complete, Timeline, volume } from './timeline';
const mockFetch = jest.fn();
jest.mock('@grafana/runtime', () => ({ getBackendSrv: () => ({ fetch: mockFetch }) }));
function row(ms: number, name = 'api', i = 0): Row {
  return {
    ms,
    ns: String(ms) + '000000',
    labels: { service_name: name },
    metadata: {},
    parsed: {},
    categorized: true,
    line: 'line ' + i,
  };
}
const pivot = 20000;

test.each([
  ['service_name', 6],
  ['job', 3],
] as const)('split around the anchor and limit parallelism for %s', async (label, max) => {
  const names = Array.from({ length: 12 }, (_, i) => 'svc.' + i);
  const timeline = new Timeline(pivot, names, label);
  let concurrent = 0,
    peak = 0;
  const read = jest.fn(async () => {
    peak = Math.max(peak, ++concurrent);
    await Promise.resolve();
    concurrent--;
    return [];
  });
  const tasks = timeline.initial();
  expect(tasks.slice(0, 2)).toEqual([
    { service: names[0], from: 5000, to: pivot, direction: 'backward' },
    { service: names[0], from: pivot, to: 40000, direction: 'forward' },
  ]);
  await timeline.request(read, tasks, new AbortController().signal);
  expect(peak).toBe(max);
  expect(read).toHaveBeenCalledTimes(24);
  for (const task of tasks) {
    expect(read).toHaveBeenCalledWith('{' + label + '="' + task.service + '"}', task, 1000);
  }
  expect(timeline.extend('forward')[0]).toMatchObject({ from: 40000, to: 80000 });
  expect(timeline.extend('backward')[0]).toMatchObject({ from: -25000, to: 5000 });
});

test('only retry the failed service and remove it without reading adjacent slices', async () => {
  const signal = new AbortController().signal;
  const timeline = new Timeline(pivot, ['api'], 'service_name');
  await timeline.request(async (_, slice) => [row(slice.from)], timeline.initial(), signal);
  const read = jest.fn(async (_expr: string, slice: Slice) => {
    if (slice.direction === 'forward') {
      throw new Error('offline');
    }
    return [row(slice.from, 'cart')];
  });
  await timeline.request(read, timeline.initial(['cart']), signal);
  expect(read).toHaveBeenCalledTimes(2);
  expect(timeline.gaps).toMatchObject([{ service: 'cart', from: pivot, to: 40000, message: 'offline' }]);
  await timeline.request(async () => [row(pivot, 'cart')], timeline.gaps, signal);
  expect(timeline.gaps).toEqual([]);
  expect(timeline.rows).toHaveLength(4);
  timeline.remove('cart');
  expect(timeline.rows).toEqual([row(5000), row(pivot)]);
  expect(timeline.extend('forward')).toEqual([{ from: 40000, to: 340000, direction: 'forward', service: 'api' }]);
});

test('cap rounds inward on both sides and skips a single overloaded millisecond', () => {
  const timeline = new Timeline(pivot, ['api'], 'service_name');
  const [before, after] = timeline.initial();
  const rows = Array.from({ length: 1000 }, (_, i) => row(pivot + i));
  expect(complete(after, rows).gaps).toMatchObject([{ from: pivot + 999, to: 40000 }]);
  expect(
    complete(
      before,
      rows.map((r) => row(r.ms - 1000))
    ).gaps
  ).toMatchObject([{ from: 5000, to: pivot - 999 }]);
  const stuck = complete(
    after,
    rows.map((_, i) => row(pivot, 'api', i))
  );
  expect(stuck.rows).toHaveLength(0);
  expect(stuck.gaps).toMatchObject([
    { from: pivot, to: pivot + 1, blocked: true },
    { from: pivot + 1, to: 40000 },
  ]);
});
test('trim whole milliseconds while preserving the anchor and the five-thousand-row limit', async () => {
  const timeline = new Timeline(pivot, ['api', 'a', 'b', 'c', 'd', 'e'], 'service_name');
  await timeline.request(
    async (expr, slice) =>
      Array.from({ length: 900 }, (_, i) => row(slice.direction === 'forward' ? pivot + i : pivot - 1 - i, expr)),
    timeline.initial(),
    new AbortController().signal
  );
  expect(timeline.trimmed).toBe(true);
  expect(timeline.rows.length).toBeLessThanOrEqual(5000);
  expect(timeline.rows.length).toBeGreaterThan(4900);
  expect(timeline.from).toBeLessThan(pivot);
  expect(timeline.to).toBeGreaterThan(pivot);
  expect(timeline.extend('backward')[0].to).toBe(timeline.from);
});
test('aborting a batch commits no rows or coverage', async () => {
  const controller = new AbortController();
  const timeline = new Timeline(pivot, ['api'], 'service_name');
  await expect(
    timeline.request(
      async () => {
        controller.abort();
        return [row(pivot)];
      },
      timeline.initial(),
      controller.signal
    )
  ).rejects.toHaveProperty('name', 'AbortError');
  expect(timeline.rows).toEqual([]);
});
test('stored bytes include streams without levels, error bytes and per-bucket partial flags', async () => {
  const series = { metric: { service_name: 'api' }, values: [[0, '2']] };
  const result = [
    ...Array(1999).fill(series),
    {
      metric: { service_name: 'api', level: 'error' },
      values: [
        [0, '3'],
        [30, '7'],
      ],
    },
  ];
  mockFetch.mockReturnValue(of({ data: { data: { result } } }));
  const data = await volume({ ...defaults, datasourceUid: 'source' }, 900000, new AbortController().signal);
  expect(mockFetch.mock.calls[0][0].params).toMatchObject({
    query: '{service_name=~".+", level=~".*"}',
    limit: 2000,
    targetLabels: 'service_name,level',
    step: 30,
  });
  expect(data.strips.get('api')?.bytes.slice(0, 2)).toEqual([4001, 7]);
  expect(data.strips.get('api')?.errors.slice(0, 2)).toEqual([3, 7]);
  expect(data.partial.slice(0, 2)).toEqual([true, false]);
});

test('show only the common interval after a cap and retry just its missing slice', async () => {
  const signal = new AbortController().signal;
  const timeline = new Timeline(pivot, ['busy', 'quiet'], 'service_name');
  await timeline.request(
    async (expr, slice) => {
      if (slice.direction === 'backward') {
        return [];
      }
      if (expr.includes('quiet')) {
        return [row(pivot + 5000, 'quiet')];
      }
      return Array.from({ length: 1000 }, (_, i) => row(pivot + i, 'busy'));
    },
    timeline.initial(),
    signal
  );
  expect(timeline.window().to).toBe(pivot + 999);
  expect(timeline.window().rows).toHaveLength(999);
  const retry = timeline.extend('forward');
  expect(retry).toMatchObject([{ service: 'busy', from: pivot + 999, to: 40000 }]);
  await timeline.request(async () => [row(pivot + 999, 'busy')], retry, signal);
  expect(timeline.window().to).toBe(40000);
  expect(timeline.window().rows).toHaveLength(1001);
  expect(timeline.gaps).toEqual([]);
});

test('identical copies survive a read while overlapping slices do not double them', async () => {
  const t = new Timeline(pivot, ['api'], 'service_name');
  const read = async () => [row(pivot), row(pivot)];
  const tasks = t.initial().slice(1);
  await t.request(read, tasks, new AbortController().signal);
  await t.request(read, tasks, new AbortController().signal);
  expect(t.rows).toEqual([row(pivot), row(pivot)]);
});
test('only selected services use the long strip window', async () => {
  mockFetch.mockReturnValue(of({ data: { data: { result: [] } } }));
  await volume(defaults, 900000, new AbortController().signal, ['abc']);
  expect(mockFetch.mock.calls.at(-1)[0].params).toMatchObject({
    query: '{service_name="abc", level=~".*"}',
    start: 0,
    end: 1800,
  });
  await volume(defaults, 900000, new AbortController().signal, []);
  expect(mockFetch.mock.calls.at(-1)[0].params).toMatchObject({ start: 870, end: 960 });
});
