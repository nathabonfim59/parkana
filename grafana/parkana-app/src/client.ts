import {
  CoreApp,
  DataQueryRequest,
  DataSourceApi,
  FieldType,
  LoadingState,
  PanelData,
  TimeRange,
  rangeUtil,
} from '@grafana/data';
import { getBackendSrv, getDataSourceSrv } from '@grafana/runtime';
import { from, fromEvent, lastValueFrom, takeUntil, tap, type Observable } from 'rxjs';
import { classify, countLogs } from './search';
import { queries, Query, Settings } from './queries';

function requireLoki(uid: string) {
  if (!/^[\w-]+$/.test(uid) || getDataSourceSrv().getInstanceSettings(uid)?.type !== 'loki') {
    throw new Error('Choose a Loki data source connected to Parkana.');
  }
}

export async function verifyDatasource(uid: string, signal: AbortSignal) {
  requireLoki(uid);
  return parkanaVersion(uid, signal);
}

async function parkanaVersion(uid: string, signal: AbortSignal) {
  const response = await lastValueFrom(
    getBackendSrv()
      .fetch<{ parkanaVersion?: string }>({
        url: `/api/datasources/proxy/uid/${uid}/loki/api/v1/status/buildinfo`,
        showErrorAlert: false,
      })
      .pipe(takeUntil(fromEvent(signal, 'abort')))
  );
  if (!response.data.parkanaVersion) {
    throw new Error('This Loki data source does not point to Parkana. Check the server URL.');
  }
  return response.data.parkanaVersion;
}

export interface Rule {
  annotations?: Record<string, string>;
  health?: string;
  isPaused?: boolean;
  lastEvaluation?: string;
  query?: string;
  name: string;
  uid?: string;
  queriedDatasourceUIDs?: string[];
  state: string;
  labels?: Record<string, string>;
  alerts?: Array<{ value?: string; activeAt?: string; state: string; labels: Record<string, string> }>;
}

interface RulesResponse {
  data: { groups: Array<{ rules: Rule[] }> };
}

export function firingRules(groups: RulesResponse['data']['groups'], label: string) {
  return groups.flatMap((group) =>
    group.rules.flatMap((rule) => {
      if (rule.state !== 'firing') {
        return [];
      }
      const instances =
        rule.alerts?.filter((alert) => ['firing', 'alerting'].includes(alert.state.toLowerCase())) ?? [];
      return (instances.length ? instances : [rule]).map((instance) => ({
        service:
          instance.labels?.[label] ?? instance.labels?.service ?? rule.labels?.[label] ?? rule.labels?.service ?? '',
        name: rule.name,
        uid: rule.uid,
        activeAt: 'activeAt' in instance ? instance.activeAt : undefined,
        labels: rule.labels?.parkana_apm === 'true' ? instance.labels : undefined,
        when: rule.lastEvaluation,
      }));
    })
  );
}

export type Firing = Array<{
  name: string;
  uid?: string;
  service: string;
  activeAt?: string;
  when?: string;
  labels?: Record<string, string>;
}>;

export async function listRules(settings: Settings, signal: AbortSignal) {
  const response = await lastValueFrom(
    getBackendSrv()
      .fetch<RulesResponse>({
        url: '/api/prometheus/grafana/api/v1/rules',
        params: { datasource_uid: settings.datasourceUid },
        showErrorAlert: false,
      })
      .pipe(takeUntil(fromEvent(signal, 'abort')))
  );
  return response.data.data.groups.map((group) => ({
    rules: group.rules.filter(
      (rule) => !rule.queriedDatasourceUIDs || rule.queriedDatasourceUIDs.includes(settings.datasourceUid)
    ),
  }));
}

export interface Results {
  panels: Record<string, PanelData>;
  rules?: Firing;
  problems: Record<string, string>;
  range: TimeRange;
  timeZone: string;
  step: number;
  fetched: number;
}

export function reason(error: unknown) {
  if (typeof error === 'object' && error !== null) {
    if ('status' in error && (error.status === 403 || error.status === 401)) {
      return 'Access denied';
    }
    if ('message' in error && error.message) {
      return String(error.message);
    }
  }
  return 'Request failed';
}

export async function load(
  settings: Settings,
  service: string | undefined,
  range: TimeRange,
  timeZone: string,
  signal: AbortSignal,
  expr?: string
): Promise<Results> {
  const span = range.to.valueOf() - range.from.valueOf();
  const requests: Record<string, Query> = expr === undefined ? queries(settings, span, service) : {};
  if (expr !== undefined) {
    const type = classify(expr);
    if (type === 'unknown') {
      throw new Error('Cannot classify this query. Open in Explore to inspect it.');
    }
    if (type === 'logs') {
      requests.latest = { expr, queryType: 'range', maxLines: 150 };
      requests.total = { expr: countLogs(expr, span + 'ms'), queryType: 'instant' };
      requests.levels = { expr: countLogs(expr, '$__auto'), queryType: 'range' };
    } else {
      requests.metric = { expr, queryType: 'range' };
    }
  }
  const uid = settings.datasourceUid;
  signal.throwIfAborted();
  requireLoki(uid);
  // Grafana fetches Loki settings and code on first use. Load them once while
  // checking the server, but do not dispatch any queries until both succeed.
  const [source] = await Promise.all([getDataSourceSrv().get(uid), parkanaVersion(uid, signal)]);
  signal.throwIfAborted();
  const interval = rangeUtil.calculateInterval(range, 60, '1s');
  const panels: Results['panels'] = {};
  const problems: Results['problems'] = {};
  async function run([id, query]: [string, Query]) {
    try {
      panels[id] = await querySource(source, uid, range, timeZone, query, signal);
    } catch (error) {
      problems[id] = reason(error);
    }
  }
  await Promise.all(Object.entries(requests).map(run));
  signal.throwIfAborted();
  if (!Object.keys(panels).length) {
    throw new Error(problems.latest ?? problems.metric ?? problems.total);
  }
  return { panels, problems, range, timeZone, step: interval.intervalMs, fetched: Date.now() };
}

export function totals(panel: PanelData | undefined, label: string) {
  const result = new Map<string, number>();
  for (const frame of panel?.series ?? []) {
    // The Loki plugin pivots instant results into a table. Untransformed
    // responses carry the grouping label on the value field instead.
    const field = frame.fields.find((f) => f.type === FieldType.number);
    const names = frame.fields.find((f) => f.type === FieldType.string && f.name === label);
    for (let i = 0; field && i < frame.length; i++) {
      const name = names?.values[i] ?? field.labels?.[label];
      if (name && Number.isFinite(field.values[i])) {
        result.set(name, field.values[i]);
      }
    }
  }
  return result;
}

export async function execute(
  uid: string,
  range: TimeRange,
  timeZone: string,
  query: Query,
  signal: AbortSignal
): Promise<PanelData> {
  signal.throwIfAborted();
  const source = await getDataSourceSrv().get(uid);
  return querySource(source, uid, range, timeZone, query, signal);
}

async function querySource(
  source: DataSourceApi,
  uid: string,
  range: TimeRange,
  timeZone: string,
  query: Query,
  signal: AbortSignal
): Promise<PanelData> {
  signal.throwIfAborted();
  const interval = rangeUtil.calculateInterval(range, 60, '1s');
  const target = { ...query, refId: 'A', datasource: { type: 'loki', uid }, direction: query.direction ?? 'backward' };
  const request: DataQueryRequest<typeof target> = {
    requestId: 'parkana-' + crypto.getRandomValues(new Uint32Array(2)).join('-'),
    ...interval,
    targets: [target],
    range,
    timezone: timeZone,
    scopedVars: {},
    app: CoreApp.Unknown,
    startTime: Date.now(),
    maxDataPoints: 60,
  };

  const watch = watchRequest(request.requestId);
  try {
    let failure: unknown;
    const response = await lastValueFrom(
      from(source.query(request)).pipe(
        tap((value) => {
          failure ??=
            value.errors?.[0] ??
            (value as { error?: unknown }).error ??
            (value.state === LoadingState.Error ? new Error('Query failed') : undefined);
        }),
        takeUntil(fromEvent(signal, 'abort'))
      )
    );
    signal.throwIfAborted();
    if (failure) {
      throw failure;
    }
    if (watch.failed()) {
      throw new Error('Could not reach the data source.');
    }
    if (!watch.subscription && !response.data.length) {
      throw new Error(unconfirmed);
    }
    return { state: LoadingState.Done, series: response.data, timeRange: range, request };
  } catch (error) {
    signal.throwIfAborted();
    throw error;
  } finally {
    watch.subscription?.unsubscribe();
  }
}

// Grafana 13.3's Loki plugin can turn a network failure into Done with no frames.
// Only the backend inspector distinguishes that from a successful empty result.
// It is not in the public BackendSrv contract, so keep the runtime check local.
export const unconfirmed = 'Empty result could not be confirmed.';
interface Inspection {
  requestId?: string;
  response?: { ok?: boolean; status?: number; message?: string };
}
function watchRequest(id: string) {
  const backend = getBackendSrv() as { getInspectorStream?: () => Observable<Inspection> };
  let failed = false;
  const subscription = backend.getInspectorStream?.().subscribe({
    next: ({ requestId, response }) => {
      if (!response || !requestId?.startsWith(id)) {
        return;
      }
      // Query splitting adds numeric child IDs, e.g. parkana-7-42_1.
      if (requestId !== id && !/^_\d+$/.test(requestId.slice(id.length))) {
        return;
      }
      if (response.ok === false || (response.status ?? 0) >= 400 || (!response.status && response.message)) {
        failed = true;
      }
    },
  });
  return { subscription, failed: () => failed };
}
