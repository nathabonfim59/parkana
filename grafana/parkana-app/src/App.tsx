import { AlertsPage, EvaluationBanner } from './pages/Alerts';
import { SavedPage } from './pages/Saved';
import React, { useEffect, useMemo, useRef, useState, useSyncExternalStore } from 'react';
import { AbsoluteTimeRange, AppRootProps, getTimeZone, RawTimeRange } from '@grafana/data';
import { config, locationService, PluginPage } from '@grafana/runtime';
import { Alert, Button, LinkButton, TimeRangePicker } from '@grafana/ui';
import { Shell, Refresh, RuleProvider, useRuleList } from './components/Shell';
import { load, reason } from './client';
import { QueryState, QueryStatus } from './components/QueryStatus';
import { base, bounds, format, id, logo, parseRange, timeParams, rangeCaption } from './navigation';
import { defaults, Settings, validate } from './queries';
import { compile, filters, Filters, Memory, remembered } from './search';
import { Logs } from './pages/Logs';
import { Investigate } from './pages/Investigate';
import { Services } from './pages/Services';
import { canConfigure } from './pages/ConfigPage';

function subscribe(update: () => void) {
  return locationService.getHistory().listen(update);
}

export function App({ meta }: AppRootProps<Settings>) {
  const loc = useSyncExternalStore(subscribe, () => locationService.getLocation());
  const params = new URLSearchParams(loc.search);
  const settings = useMemo(() => ({ ...defaults, ...meta.jsonData }), [meta.jsonData]);
  const { orgRole, permissions } = config.bootData.user;
  const admin = canConfigure(orgRole, permissions);
  const invalid = validate(settings);
  const zone = params.get('timezone') || getTimeZone();
  const changed = Boolean(params.get('ds') && params.get('ds') !== settings.datasourceUid);
  let service: string | undefined;
  try {
    service = decodeURIComponent(loc.pathname.split('/services/')[1] || '') || undefined;
    if (changed) {
      throw new Error('The data source has changed since this link was created.');
    }
    if (invalid) {
      throw new Error(invalid);
    }
    parseRange(params, zone);
  } catch (error) {
    return (
      <PluginPage pageNav={{ text: invalid ? 'Configure Parkana' : 'Open Parkana', img: logo() }}>
        <Alert severity="warning" title={reason(error)}>
          {invalid ? (
            admin ? (
              <LinkButton href={config.appSubUrl + '/plugins/' + id + '?page=settings'}>Configure Parkana</LinkButton>
            ) : (
              'Ask a Grafana administrator to configure Parkana.'
            )
          ) : (
            <Button onClick={() => locationService.push(base + '/services')}>
              {changed ? 'Open configured services' : 'Reset range'}
            </Button>
          )}
        </Alert>
      </PluginPage>
    );
  }
  // Grafana 13.3's Add to dashboard form pushes a relative dashboard path
  // in the current tab. Resolve those two destinations at Grafana's root.
  const destination = loc.pathname.slice(base.length);
  if (loc.pathname.startsWith(base + '/') && (destination === '/dashboard/new' || destination.startsWith('/d/'))) {
    return <DashboardDestination path={destination + loc.search + loc.hash} />;
  }
  return (
    <RuleProvider key={settings.datasourceUid} settings={settings}>
      <Pages params={params} service={service} settings={settings} zone={zone} />
    </RuleProvider>
  );
}
function Pages({
  settings,
  zone,
  service,
  params,
}: {
  settings: Settings;
  zone: string;
  service?: string;
  params: URLSearchParams;
}) {
  const loc = locationService.getLocation();
  if (loc.pathname === base + '/alerts') {
    return <AlertsPage settings={settings} zone={zone} focusRule={remembered(loc.state)?.focusRule} />;
  }
  if (loc.pathname === base + '/saved') {
    return (
      <Shell route="saved">
        <SavedPage settings={settings} />
      </Shell>
    );
  }
  const memory = remembered(loc.state);
  if (loc.pathname === base + '/investigate') {
    return (
      <Shell route="investigate">
        <Investigate
          key={params.get('at') + ':' + (loc.state as { parkana?: string })?.parkana}
          zone={zone}
          settings={settings}
          params={params}
          anchor={memory?.anchor}
          memory={memory}
        />
      </Shell>
    );
  }
  const search =
    loc.pathname === base + '/logs' || loc.pathname === base + '/regex'
      ? { ...filters(params), raw: memory?.expr ?? params.get('expr') ?? '' }
      : undefined;
  const identity = new URLSearchParams(params);
  identity.delete('refresh');
  return (
    <Report
      search={search}
      builder={loc.pathname === base + '/regex'}
      memory={memory}
      key={JSON.stringify([loc.pathname, identity.toString(), (loc.state as { parkana?: string })?.parkana])}
      service={service}
      params={params}
      settings={settings}
      zone={zone}
    />
  );
}

function DashboardDestination({ path }: { path: string }) {
  useEffect(() => locationService.replace(path), [path]);
  return null;
}

function Report({
  search,
  builder,
  memory,
  service,
  settings,
  params,
  zone,
}: {
  service?: string;
  search?: Filters;
  builder: boolean;
  memory?: Memory;
  settings: Settings;
  params: URLSearchParams;
  zone: string;
}) {
  let expr: string | undefined;
  let problem = '';
  if (search) {
    try {
      if (params.has('raw') && !search.raw) {
        throw new Error('The private LogQL query expired. Enter a new query or choose filters.');
      }
      expr = compile(settings, search);
    } catch (error) {
      problem = reason(error);
    }
  }
  const status = useRuleList();
  const [range, setRange] = useState(() => parseRange(params, zone));
  const [state, setState] = useState<QueryState>({ loading: true });
  const request = useRef<AbortController | null>(null);
  useEffect(() => {
    const controller = new AbortController();
    request.current = controller;
    const pending = problem
      ? Promise.reject(new Error(problem))
      : load(settings, service, range, zone, controller.signal, expr);
    pending
      .then((data) => {
        if (!controller.signal.aborted) {
          setState((previous) => {
            // A failed page refresh must not detach its open reader or
            // combine old lines with a new count and a different time range.
            if (data.problems.latest && previous.data?.panels.latest) {
              return { loading: false, data: previous.data, error: data.problems.latest };
            }
            return { loading: false, data };
          });
        }
      })
      .catch((error) => {
        if (!controller.signal.aborted) {
          setState((previous) => ({ loading: false, data: previous.data, error: reason(error) }));
        }
      });
    return () => controller.abort();
  }, [settings, service, range, zone, expr, problem]);
  function refresh() {
    if (state.loading) {
      return;
    }
    status.reload();
    setState((previous) => ({ loading: true, data: previous.data }));
    setRange(parseRange(params, zone));
  }
  function cancel() {
    request.current?.abort();
    status.cancel();
    setState((previous) => ({ loading: false, data: previous.data }));
  }
  function updateTime(values: Record<string, string | number>) {
    const next = new URLSearchParams(params);
    for (const [key, value] of Object.entries(values)) {
      next.set(key, String(value));
    }
    const { pathname, state } = locationService.getLocation();
    locationService.push({ pathname, search: next.toString(), state });
  }
  function absolute({ from, to }: AbsoluteTimeRange) {
    updateTime({ from: Math.round(from), to: Math.round(to) });
  }
  function change(raw: RawTimeRange) {
    updateTime(Object.fromEntries(timeParams(raw, zone)));
  }
  const current = state.data?.range ?? range;
  const from = current.from.valueOf();
  const to = current.to.valueOf();
  const half = (to - from) / 2;
  const [started] = useState(Date.now);
  const cutoff = (state.data?.fetched ?? started) - settings.uploadDelay * 60000;
  const week = config.bootData.user.weekStart;
  const name = builder ? 'Regex builder' : search ? 'Logs' : service || 'Services';
  return (
    <Shell
      route={builder ? 'regex' : search ? 'logs' : 'services'}
      title={name}
      controls={
        <>
          <TimeRangePicker
            value={current}
            timeZone={zone}
            weekStart={week === 'monday' || week === 'saturday' || week === 'sunday' ? week : undefined}
            onChange={(next) => change(next.raw)}
            onChangeTimeZone={(timezone) => updateTime({ timezone })}
            onMoveBackward={() => absolute({ from: from - half, to: to - half })}
            onMoveForward={() => absolute({ from: from + half, to: to + half })}
            onZoom={() => absolute({ from: from - half, to: to + half })}
          />
          <Refresh
            busy={state.loading}
            moving={[current.raw.from, current.raw.to].some(
              (bound) => typeof bound === 'string' && bound.startsWith('now')
            )}
            refresh={refresh}
            cancel={cancel}
          />
        </>
      }
    >
      <h1 className="apm-sr">Parkana · {name}</h1>
      <div className="apm-flex apm-note" style={{ justifyContent: 'flex-end', paddingBlock: 4, gap: '2px 12px' }}>
        {service && (
          <button
            className="apm-link"
            style={{ marginRight: 'auto' }}
            onClick={() =>
              locationService.push(base + '/services?' + timeParams({ from: current.from, to: current.to }, zone))
            }
          >
            ‹ All services
          </button>
        )}
        <span title={bounds(current, zone)}>{rangeCaption(current, zone)}</span>
        {typeof current.raw.from !== 'string' && (
          <button className="apm-link" onClick={() => change({ from: 'now-1h', to: 'now' })}>
            Reset zoom
          </button>
        )}
        {settings.uploadDelay > 0 && cutoff < to && (
          <>
            <span title={format(cutoff, zone)}>Logs after {format(cutoff, zone).slice(11, 16)} may still arrive</span>
            {cutoff > from && (
              <button className="apm-link" onClick={() => absolute({ from, to: cutoff })}>
                End at {format(cutoff, zone).slice(11)}
              </button>
            )}
          </>
        )}
      </div>
      {memory?.alert && <EvaluationBanner alert={memory.alert} zone={zone} range={current} />}
      {!search && status.problem && (
        <div role="status">
          Alert status unavailable. {status.problem} {status.fetched && 'Last updated ' + format(status.fetched, zone)}{' '}
          <button className="apm-link" onClick={status.reload}>
            Retry
          </button>
        </div>
      )}
      <QueryStatus
        state={state}
        cancel={cancel}
        retry={refresh}
        description={(service || 'service') + ' logs for ' + bounds(range, zone)}
      />
      {search ? (
        <Logs
          builder={builder}
          memory={memory}
          zone={zone}
          settings={settings}
          applied={search}
          range={current}
          result={state.data}
          expr={expr ?? ''}
          onZoom={absolute}
          refresh={refresh}
        />
      ) : (
        state.data && (
          <Services
            settings={settings}
            result={{ ...state.data, rules: status.firing }}
            service={service}
            onZoom={absolute}
          />
        )
      )}
    </Shell>
  );
}
