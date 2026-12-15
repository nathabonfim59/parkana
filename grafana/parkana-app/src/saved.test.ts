import { canWrite, listSaved, openSaved, readDashboard, saveQuery, Dashboard } from './saved';
import { defaults } from './queries';
import { filters } from './search';
const mockGet = jest.fn(),
  mockPut = jest.fn(),
  mockPost = jest.fn();
jest.mock('@grafana/runtime', () => ({
  config: {
    namespace: 'org-42',
    bootData: { user: { orgRole: 'Viewer', permissions: { 'dashboards:create': true, 'alert.rules:create': true } } },
  },
  getBackendSrv: () => ({ get: mockGet, put: mockPut, post: mockPost }),
}));
const ds = { ...defaults, datasourceUid: 'parkana', folderUid: 'logs' };
const source = { type: 'loki', uid: ds.datasourceUid };
const query = { expr: '{service_name="cart"}', filters: filters(new URLSearchParams({ service: 'cart' })) };
function doc(): Dashboard {
  return {
    metadata: { name: 'test', resourceVersion: '9', annotations: { 'grafana.app/folder': 'logs' } },
    spec: {
      title: 'Test',
      tags: ['parkana-apm'],
      panels: [
        {
          title: 'Test',
          type: 'logs',
          datasource: source,
          targets: [{ expr: query.expr, datasource: source, parkanaApm: { v: 1, ...query } }],
        },
      ],
    },
  };
}
beforeEach(() => {
  jest.clearAllMocks();
});
test('Viewer never sees write controls', () => {
  expect(canWrite('dashboards:create')).toBe(false);
  expect(canWrite('alert.rules:create')).toBe(false);
});
test('list uses a single scoped search without fetching each dashboard', async () => {
  mockGet.mockResolvedValueOnce([
    { uid: 'test', folderUid: 'logs' },
    { uid: 'no', folderUid: 'other' },
  ]);
  expect(await listSaved(ds)).toEqual([{ uid: 'test', folderUid: 'logs' }]);
  expect(mockGet).toHaveBeenCalledTimes(1);
  expect(mockGet).toHaveBeenCalledWith(
    '/api/search',
    expect.objectContaining({ folderUIDs: 'logs', tag: 'parkana-apm' })
  );
});
test('native edits reopen as raw text, unknown schemas stay in Grafana', () => {
  const d = doc(),
    t = d.spec.panels[0].targets[0];
  expect(readDashboard(ds, d)?.filters).toEqual(query.filters);
  t.expr += ' |= "edited"';
  expect(readDashboard(ds, d)?.filters?.raw).toBe(t.expr);
  t.parkanaApm!.v = 2;
  expect(readDashboard(ds, d)).toBeUndefined();
});
test.each(['folder', 'tag', 'panels', 'targets', 'source', 'revision'])(
  'refuse stale or repurposed dashboards after %s changes',
  async (key) => {
    const d = doc(),
      original = readDashboard(ds, d)!;
    if (key === 'folder') {
      d.metadata.annotations = {};
    }
    if (key === 'tag') {
      d.spec.tags = [];
    }
    if (key === 'panels') {
      d.spec.panels.push(d.spec.panels[0]);
    }
    if (key === 'targets') {
      d.spec.panels[0].targets.push(d.spec.panels[0].targets[0]);
    }
    if (key === 'source') {
      d.spec.panels[0].targets[0].datasource = { ...source, uid: 'other' };
    }
    if (key === 'revision') {
      d.metadata.resourceVersion = '10';
    }
    mockGet.mockResolvedValueOnce(d);
    await expect(saveQuery(ds, 'changed', query, original)).rejects.toThrow('Reload');
    expect(mockPut).not.toHaveBeenCalled();
  }
);
test('PUT uses the loaded revision and the active Grafana namespace', async () => {
  mockGet.mockResolvedValue(doc());
  const original = await openSaved(ds, 'test');
  mockPut.mockResolvedValueOnce(doc());
  await saveQuery(ds, 'changed', query, original);
  expect(mockPut).toHaveBeenCalledWith(
    '/apis/dashboard.grafana.app/v1/namespaces/org-42/dashboards/test',
    expect.objectContaining({ metadata: expect.objectContaining({ resourceVersion: '9' }) })
  );
});
test('General folder uses Grafana default grants like the native dashboard creator', async () => {
  mockPost.mockResolvedValueOnce(doc());
  await saveQuery({ ...ds, folderUid: '' }, 'new', query);
  expect(mockPost.mock.calls[0][1].metadata.annotations).toEqual({ 'grafana.app/grant-permissions': 'default' });
});

test('a regex query keeps its source service and reopens with the pattern intact', () => {
  const d = doc();
  const target = d.spec.panels[0].targets[0];
  const expr = query.expr + ' |= "payment"';
  target.expr = expr;
  target.parkanaApm = { v: 1, ...query, expr, named: { base: expr, parsed: expr, fields: [] } };
  expect(readDashboard(ds, d)?.filters).toEqual({ ...query.filters, raw: expr });
});

test('dashboard samples are bounded and tied to the exact target', () => {
  const d = doc(),
    t = d.spec.panels[0].targets[0];
  t.parkanaApm!.samples = ['payment failed in 412 ms'];
  expect(readDashboard(ds, d)?.samples).toEqual(t.parkanaApm!.samples);
  t.parkanaApm!.samples = ['a'.repeat(2001)];
  expect(readDashboard(ds, d)?.samples).toBeUndefined();
  t.parkanaApm!.samples = Array(21).fill('row');
  expect(readDashboard(ds, d)?.samples).toBeUndefined();
  t.parkanaApm!.samples = ['valid'];
  t.expr += ' |= "edited"';
  expect(readDashboard(ds, d)?.samples).toBeUndefined();
});
