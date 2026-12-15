import { dateTime, LoadingState } from '@grafana/data';
import { Observable, Subject, of, throwError } from 'rxjs';
import { load, verifyDatasource, listRules, execute, unconfirmed } from './client';
import { defaults } from './queries';

const mockFetch = jest.fn();
const mockQuery = jest.fn();
const mockGet = jest.fn(async () => ({ query: mockQuery }));
const mockInspector = new Subject<unknown>();
let mockAvailable = true;
jest.mock('@grafana/runtime', () => ({
  getBackendSrv: () => ({ fetch: mockFetch, getInspectorStream: mockAvailable ? () => mockInspector : undefined }),
  getDataSourceSrv: () => ({
    getInstanceSettings: () => ({ type: 'loki' }),
    get: mockGet,
  }),
}));

const settings = { ...defaults, datasourceUid: 'parkana' };
const from = dateTime(0);
const to = dateTime(3600000);
const range = { from, to, raw: { from, to } };
beforeEach(() => {
  jest.clearAllMocks();
  mockAvailable = true;
  mockFetch.mockReturnValueOnce(of({ data: { parkanaVersion: '1.2.2' } }));
});

test('rejects other Loki implementations before querying', async () => {
  mockFetch.mockReset().mockReturnValue(of({ data: { version: '3.0' } }));
  await expect(verifyDatasource('loki', new AbortController().signal)).rejects.toThrow('does not point to Parkana');
  expect(mockQuery).not.toHaveBeenCalled();
});

test('load Loki once during verification and wait for Parkana before querying', async () => {
  const check = new Subject<unknown>();
  mockFetch.mockReset().mockReturnValueOnce(check);
  mockQuery.mockReturnValue(of({ data: [] }));
  const pending = load(settings, 'cart', range, 'utc', new AbortController().signal);
  expect(mockFetch).toHaveBeenCalledTimes(1);
  expect(mockGet).toHaveBeenCalledTimes(1);
  await Promise.resolve();
  expect(mockQuery).not.toHaveBeenCalled();
  check.next({ data: { parkanaVersion: '1.2.2' } });
  check.complete();
  await pending;
  expect(mockGet).toHaveBeenCalledTimes(1);
  expect(mockQuery).toHaveBeenCalledTimes(5);
});

test('scope alert lookup and keep data after a denied request', async () => {
  mockFetch.mockReturnValueOnce(throwError(() => ({ status: 403 })));
  mockQuery.mockReturnValue(of({ data: [], state: LoadingState.Done }));
  mockQuery.mockReturnValueOnce(of({ data: [], state: LoadingState.Error, errors: [{ message: 'timeout' }] }));
  const signal = new AbortController().signal;
  const [result] = await Promise.all([
    load(settings, undefined, range, 'utc', signal),
    expect(listRules(settings, signal)).rejects.toEqual({ status: 403 }),
  ]);
  expect(mockFetch).toHaveBeenCalledWith(expect.objectContaining({ params: { datasource_uid: 'parkana' } }));
  expect(result.rules).toBeUndefined();
  expect(result.problems).toEqual({ total: 'timeout' });
  expect(result.panels.errors.state).toBe(LoadingState.Done);
});

test('cancel unsubscribes every in-flight query and the rules request', async () => {
  const controller = new AbortController();
  const cleanup = jest.fn();
  const pending = new Observable(() => cleanup);
  mockFetch.mockReturnValueOnce(pending);
  mockQuery.mockImplementation(() => {
    queueMicrotask(() => controller.abort());
    return pending;
  });
  const report = load(settings, undefined, range, 'utc', controller.signal);
  const rules = listRules(settings, controller.signal);
  await Promise.all([expect(report).rejects.toHaveProperty('name', 'AbortError'), expect(rules).rejects.toBeDefined()]);
  expect(cleanup).toHaveBeenCalledTimes(mockQuery.mock.calls.length + 1);
});

test('raw metrics pass through without a second count or listing', async () => {
  const expr = 'sum by (job) (rate({job="billing"}[1m]))';
  mockQuery.mockReturnValue(of({ data: [] }));
  const result = await load(settings, undefined, range, 'utc', new AbortController().signal, expr);
  expect(Object.keys(result.panels)).toEqual(['metric']);
  expect(mockQuery.mock.calls[0][0].targets[0]).toMatchObject({ expr, queryType: 'range' });
});

test('the histogram and instant total use the same parsed lines and drop parser errors', async () => {
  const expr = '{service_name="test"} | logfmt';
  mockQuery.mockReturnValue(of({ data: [] }));
  await load(settings, undefined, range, 'utc', new AbortController().signal, expr);
  expect(mockQuery.mock.calls.map(([request]) => request.targets[0])).toMatchObject([
    { expr, queryType: 'range', maxLines: 150 },
    { expr: 'sum(count_over_time(' + expr + ' | drop __error__ [3600000ms]))', queryType: 'instant' },
    { expr: 'sum(count_over_time(' + expr + ' | drop __error__ [$__auto]))', queryType: 'range' },
  ]);
});

test('an unknown query never runs as logs', async () => {
  await expect(load(settings, undefined, range, 'utc', new AbortController().signal, 'mystery()')).rejects.toThrow(
    'Open in Explore'
  );
  expect(mockQuery).not.toHaveBeenCalled();
});

const run = (signal = new AbortController().signal) =>
  execute('parkana', range, 'utc', { expr: '{job="test"}', queryType: 'range' }, signal);
test.each(['', '_1'])('reports swallowed fetch failure for request suffix %s', async (suffix) => {
  mockQuery.mockImplementationOnce(({ requestId }) => {
    mockInspector.next({ requestId: requestId + suffix, response: { message: 'Failed to fetch' } });
    return of({ state: LoadingState.Streaming, data: [] }, { state: LoadingState.Done, data: [] });
  });
  await expect(run()).rejects.toThrow('Could not reach');
  expect(mockInspector.observed).toBe(false);
});
test('valid empty results, simultaneous requests and similar ID prefixes are independent', async () => {
  const pending = new Subject<unknown>();
  mockQuery.mockReturnValueOnce(pending).mockImplementationOnce(({ requestId }) => {
    mockInspector.next({ requestId: requestId + '1', response: { status: 500 } });
    mockInspector.next({ requestId: mockQuery.mock.calls[0][0].requestId, response: { status: 400 } });
    pending.next({ state: LoadingState.Done, data: [] });
    pending.complete();
    return of({ state: LoadingState.Done, data: [] });
  });
  const [a, b] = await Promise.allSettled([run(), run()]);
  expect(a.status).toBe('rejected');
  expect(b.status).toBe('fulfilled');
  expect(mockInspector.observed).toBe(false);
});
test('preserves native 500 through completion even with a later empty response', async () => {
  const error = { status: 500, message: 'backend failed' };
  mockQuery.mockReturnValueOnce(
    of({ state: LoadingState.Error, data: [], error, errors: [error] }, { state: LoadingState.Done, data: [] })
  );
  await expect(run()).rejects.toEqual(error);
});
test('missing backend inspector leaves a frameless result unconfirmed', async () => {
  mockAvailable = false;
  mockQuery.mockReturnValueOnce(of({ data: [] }));
  await expect(run()).rejects.toThrow(unconfirmed);
});
test.each([false, true])('cancel wins before completion after streaming=%s', async (streaming) => {
  const controller = new AbortController();
  mockQuery.mockReturnValueOnce(
    new Observable((sub) => {
      if (streaming) {
        sub.next({ state: LoadingState.Streaming, data: [] });
      }
      controller.abort();
    })
  );
  await expect(run(controller.signal)).rejects.toHaveProperty('name', 'AbortError');
  expect(mockInspector.observed).toBe(false);
});
