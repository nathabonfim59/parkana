import { config, getBackendSrv } from '@grafana/runtime';
import { compile, Filters, NamedQuery, classify, filters } from './search';
import { Settings } from './queries';
import { unitType } from './regex/units';

export interface QueryDefinition {
  samples?: string[];
  expr: string;
  filters?: Filters;
  named?: NamedQuery;
}
interface Stored extends QueryDefinition {
  v: number;
}
interface Panel {
  type: string;
  title: string;
  datasource: { type: string; uid: string };
  targets: Array<{ expr: string; datasource: Panel['datasource']; parkanaApm?: Stored }>;
}
export interface Dashboard {
  metadata: { name: string; resourceVersion: string; annotations?: Record<string, string> };
  spec: { title: string; tags: string[]; panels: Panel[] };
}
export interface Saved extends QueryDefinition {
  uid: string;
  version: string;
  title: string;
}
const tag = 'parkana-apm';
const folder = 'grafana.app/folder';
const collection = () =>
  '/apis/dashboard.grafana.app/v1/namespaces/' + encodeURIComponent(config.namespace) + '/dashboards';
export const dashboardPath = (uid: string) => '/d/' + encodeURIComponent(uid);
export function canWrite(action: string) {
  const user = config.bootData.user;
  return user.orgRole !== 'Viewer' && !!user.permissions?.[action];
}
export function readDashboard(s: Settings, d: Dashboard): Saved | undefined {
  const { metadata, spec } = d;
  if (
    (metadata.annotations?.[folder] ?? '') !== s.folderUid ||
    !spec.tags?.includes(tag) ||
    spec.panels?.length !== 1
  ) {
    return;
  }
  const panel = spec.panels[0];
  const t = panel.targets?.[0];
  const saved = t?.parkanaApm;
  if (
    !['logs', 'timeseries'].includes(panel.type) ||
    panel.targets?.length !== 1 ||
    typeof t?.expr !== 'string' ||
    !t.expr ||
    saved?.v !== 1 ||
    !metadata.resourceVersion ||
    [panel.datasource, t.datasource].some((ds) => ds?.uid !== s.datasourceUid || ds?.type !== 'loki')
  ) {
    return;
  }
  let restored: Filters | undefined;
  try {
    const f = saved.filters;
    if (
      f &&
      Array.isArray(f.services) &&
      f.services.every((x) => typeof x === 'string') &&
      [f.key, f.value, f.contains, f.raw, f.level].every((x) => typeof x === 'string') &&
      !f.raw
    ) {
      const scope = compile(s, f);
      if (scope === t.expr) {
        restored = f;
      } else if (saved.named && saved.expr === t.expr && t.expr.startsWith(scope + ' ')) {
        restored = { ...f, raw: t.expr };
      }
    }
  } catch {
    /* An edited target still opens as raw LogQL. */
  }
  const named = saved.named;
  const verified =
    named &&
    saved.expr === t.expr &&
    [named.base, named.parsed].includes(t.expr) &&
    typeof named.base === 'string' &&
    typeof named.parsed === 'string' &&
    named.parsed.startsWith(named.base) &&
    Array.isArray(named.fields) &&
    named.fields.every(
      (f) =>
        f &&
        typeof f.name === 'string' &&
        /^[A-Za-z_][A-Za-z0-9_]*$/.test(f.name) &&
        typeof f.numeric === 'boolean' &&
        (f.unit === undefined || (typeof f.unit === 'string' && !!unitType(f.unit) && f.numeric)) &&
        named.parsed.includes('(?P<' + f.name + '>')
    );
  return {
    uid: metadata.name,
    version: metadata.resourceVersion,
    title: spec.title,
    expr: t.expr,
    filters: restored ?? { ...filters(new URLSearchParams()), raw: t.expr },
    named: verified ? named : undefined,
    samples:
      saved.expr === t.expr &&
      Array.isArray(saved.samples) &&
      saved.samples.length <= 20 &&
      saved.samples.every((line) => typeof line === 'string' && line.trim() && line.length <= 2000)
        ? saved.samples
        : undefined,
  };
}
export async function listSaved(s: Settings) {
  const hits = await getBackendSrv().get<Array<{ title: string; uid: string; folderUid?: string }>>('/api/search', {
    type: 'dash-db',
    tag,
    folderUIDs: s.folderUid || 'general',
    limit: 1000,
  });
  return hits.filter((row) => (row.folderUid ?? '') === s.folderUid);
}
function fetchDashboard(uid: string) {
  return getBackendSrv().get<Dashboard>(collection() + '/' + encodeURIComponent(uid));
}
export async function openSaved(s: Settings, uid: string) {
  const d = readDashboard(s, await fetchDashboard(uid));
  if (!d) {
    throw new Error('The dashboard no longer has a supported query in the configured folder. Open it in Grafana.');
  }
  return d;
}

export async function saveQuery(s: Settings, title: string, q: QueryDefinition, original?: Saved) {
  const old = original ? await fetchDashboard(original.uid) : undefined;
  if (old && original) {
    const current = readDashboard(s, old);
    if (!current || current.version !== original.version || current.uid !== original.uid) {
      throw new Error('This dashboard changed. Reload it or save a copy.');
    }
  }
  const datasource = { type: 'loki', uid: s.datasourceUid };
  const prior = old?.spec.panels[0];
  const panel = {
    id: 1,
    gridPos: { x: 0, y: 0, w: 24, h: 16 },
    ...prior,
    title,
    type: classify(q.expr) === 'metric' ? 'timeseries' : 'logs',
    datasource,
    targets: [
      { refId: 'A', ...prior?.targets[0], expr: q.expr, datasource, queryType: 'range', parkanaApm: { v: 1, ...q } },
    ],
  };
  const payload = {
    apiVersion: 'dashboard.grafana.app/v1',
    kind: 'Dashboard',
    metadata:
      original && old
        ? { ...old.metadata, resourceVersion: original.version }
        : {
            generateName: 'parkana-',
            annotations: {
              'grafana.app/grant-permissions': 'default',
              ...(s.folderUid ? { [folder]: s.folderUid } : {}),
            },
          },
    spec: { schemaVersion: 42, tags: [tag], time: { from: 'now-1h', to: 'now' }, ...old?.spec, title, panels: [panel] },
  };
  const srv = getBackendSrv();
  const result = original
    ? await srv.put<Dashboard>(collection() + '/' + encodeURIComponent(original.uid), payload)
    : await srv.post<Dashboard>(collection(), payload);
  return result.metadata.name;
}
