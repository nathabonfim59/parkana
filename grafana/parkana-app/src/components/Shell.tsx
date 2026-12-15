import React, { createContext, useCallback, useContext, useEffect, useMemo, useRef, useState } from 'react';
import { css } from '@emotion/css';
import { colorManipulator as color, GrafanaTheme2, PageLayoutType, rangeUtil } from '@grafana/data';
import { config, locationService, PluginPage } from '@grafana/runtime';
import { defaultIntervals, RefreshPicker, useStyles2 } from '@grafana/ui';
import { firingRules, listRules, reason, Rule } from '../client';
import { base, logo } from '../navigation';
import { Settings } from '../queries';

interface Snapshot {
  rules?: Rule[];
  fetched?: number;
  problem?: string;
  loading: boolean;
}

function useRules(settings: Settings) {
  const [snapshot, set] = useState<Snapshot>({ loading: true });
  const pending = useRef<AbortController | null>(null);
  const reload = useCallback(() => {
    if (pending.current) {
      return;
    }
    const controller = new AbortController();
    pending.current = controller;
    set((s) => ({ ...s, loading: true }));
    listRules(settings, controller.signal)
      .then((groups) => {
        if (controller.signal.aborted) {
          return;
        }
        const unique = new Map(groups.flatMap((g) => g.rules).map((r) => [r.uid ?? r.name, r]));
        const rules = Array.from(unique.values()).sort(
          (a, b) => Number(b.state === 'firing') - Number(a.state === 'firing')
        );
        set({ rules, fetched: Date.now(), loading: false });
      })
      .catch((e) => {
        if (!controller.signal.aborted) {
          set((s) => ({ ...s, problem: reason(e), loading: false }));
        }
      })
      .finally(() => {
        if (pending.current === controller) {
          pending.current = null;
        }
      });
  }, [settings]);
  const cancel = useCallback(() => {
    pending.current?.abort();
    pending.current = null;
    set((s) => ({ ...s, loading: false }));
  }, []);
  useEffect(() => {
    reload();
    return () => {
      pending.current?.abort();
      pending.current = null;
    };
  }, [reload]);
  const firing = useMemo(
    () => snapshot.rules && firingRules([{ rules: snapshot.rules }], settings.serviceLabel),
    [snapshot.rules, settings.serviceLabel]
  );
  return { ...snapshot, firing, reload, cancel };
}

const Rules = createContext<ReturnType<typeof useRules> | null>(null);
export const useRuleList = () => useContext(Rules)!;
export function RuleProvider({ settings, children }: React.PropsWithChildren<{ settings: Settings }>) {
  const value = useRules(settings);
  return <Rules.Provider value={value}>{children}</Rules.Provider>;
}

const routes = {
  services: 'Services',
  logs: 'Logs',
  investigate: 'Investigate',
  regex: 'Regex builder',
  alerts: 'Alerts',
  saved: 'Saved queries',
};
type Route = keyof typeof routes;

function link(route: Route) {
  const p = new URLSearchParams();
  const current = locationService.getSearch();
  for (const [k, v] of current) {
    if (
      k === 'timezone' ||
      (route !== 'saved' && route !== 'investigate' && k === 'refresh') ||
      (route !== 'alerts' && route !== 'saved' && route !== 'investigate' && ['from', 'to'].includes(k)) ||
      ((route === 'logs' || route === 'regex') && ['service', 'level', 'contains'].includes(k))
    ) {
      p.append(k, v);
    }
  }
  return base + '/' + route + (p.size ? '?' + p : '');
}

export function Shell({
  route,
  title,
  controls,
  children,
}: React.PropsWithChildren<{ route: Route; title?: string; controls?: React.ReactNode }>) {
  const status = useRuleList();
  const count = status.rules?.filter((r) => r.state === 'firing').length;
  const style = useStyles2(styles);
  return (
    <PluginPage
      layout={PageLayoutType.Custom}
      pageNav={{ text: title ?? routes[route], img: logo() }}
      background="primary"
    >
      <div className={style}>
        <header>
          <nav
            aria-label="Parkana"
            onKeyDown={(e) => {
              const items = Array.from(e.currentTarget.querySelectorAll('a'));
              const index = items.indexOf(e.target as HTMLAnchorElement);
              const next = { ArrowRight: index + 1, ArrowLeft: index - 1, Home: 0, End: items.length - 1 }[e.key];
              if (next !== undefined) {
                e.preventDefault();
                items[(next + items.length) % items.length].focus();
              }
            }}
          >
            {(Object.keys(routes) as Route[]).map((item) => {
              const path = link(item);
              return (
                <a
                  key={item}
                  href={config.appSubUrl + path}
                  aria-current={route === item ? 'page' : undefined}
                  onClick={(e) => {
                    if (!e.ctrlKey && !e.metaKey && !e.shiftKey && !e.altKey && e.button === 0) {
                      e.preventDefault();
                      if (item !== route || locationService.getLocation().pathname !== base + '/' + item) {
                        locationService.push(path);
                      }
                    }
                  }}
                >
                  {item === 'saved' ? (
                    <>
                      Saved<span> queries</span>
                    </>
                  ) : (
                    routes[item]
                  )}
                  {item === 'alerts' &&
                    (status.problem ? (
                      <b aria-label="Alert status unavailable">?</b>
                    ) : count ? (
                      <b aria-label={count + ' firing'}>{count}</b>
                    ) : null)}
                </a>
              );
            })}
          </nav>
          {controls && <div className="apm-controls">{controls}</div>}
        </header>
        <div className="apm-content">{children}</div>
      </div>
    </PluginPage>
  );
}

export function refreshIntervals(minimum: string) {
  const min = rangeUtil.intervalToMs(minimum || '5s');
  return defaultIntervals.filter((value) => rangeUtil.intervalToMs(value) >= min);
}

export function Refresh({
  busy,
  refresh,
  cancel,
  moving = true,
}: {
  busy: boolean;
  refresh: () => void;
  cancel: () => void;
  moving?: boolean;
}) {
  const params = locationService.getSearch();
  const intervals = refreshIntervals(config.minRefreshInterval);
  const value = intervals.find((x) => x === params.get('refresh')) ?? '';
  const tick = useRef(refresh);
  useEffect(() => {
    tick.current = refresh;
  }, [refresh]);
  useEffect(() => {
    if (!value || busy || !moving) {
      return;
    }
    const timer = setInterval(() => {
      if (document.visibilityState === 'visible') {
        tick.current();
      }
    }, rangeUtil.intervalToMs(value));
    return () => clearInterval(timer);
  }, [value, busy, moving]);
  return (
    <RefreshPicker
      intervals={intervals}
      value={value}
      text="Refresh"
      loadingText="Cancel"
      isLoading={busy}
      onRefresh={busy ? cancel : refresh}
      onIntervalChanged={(next) => {
        const { pathname, state, hash } = locationService.getLocation();
        const search = new URLSearchParams(params);
        if (next) {
          search.set('refresh', next);
        } else {
          search.delete('refresh');
        }
        locationService.replace({ pathname, search: search.toString(), hash, state });
      }}
    />
  );
}

// Grafana drawers render in a portal outside the shell. Reapply the app tokens.
export function DrawerBody({ children }: React.PropsWithChildren) {
  const style = useStyles2(styles);
  return (
    <div className={style} style={{ height: 'auto', padding: 0 }}>
      {children}
    </div>
  );
}

function styles(t: GrafanaTheme2) {
  const c = t.colors;
  const bg = c.background.primary;
  const solid = (value: string) => color.onBackground(value, bg).toHexString();
  const selected = solid(color.alpha(c.primary.main, 0.14));
  function ink(value: string, ratio = 5) {
    let result = solid(value);
    for (
      let i = 0;
      i < 12 && Math.min(color.getContrastRatio(result, bg), color.getContrastRatio(result, selected)) < ratio;
      i++
    ) {
      result = color.onBackground(color.alpha(solid(c.text.primary), 0.16), result).toHexString();
    }
    return result;
  }
  return css({
    '--apm-bg': bg,
    '--apm-sub': c.background.secondary,
    '--apm-text': ink(c.text.primary),
    '--apm-muted': ink(c.text.secondary),
    '--apm-hot': ink(c.error.text, 5.2),
    '--apm-warn': ink(c.warning.text),
    '--apm-action': ink(c.primary.text),
    '--apm-line': c.border.weak,
    '--apm-edge': ink(c.border.strong, 3.2),
    '--apm-hover': solid(c.action.hover),
    '--apm-selected': selected,
    '--apm-mono': t.typography.fontFamilyMonospace,
    height: '100%',
    minHeight: 0,
    display: 'flex',
    flexDirection: 'column',
    background: bg,
    color: 'var(--apm-text)',
    paddingInline: 16,
    containerType: 'inline-size',
    fontVariantNumeric: 'tabular-nums',
    '& > header': {
      display: 'flex',
      alignItems: 'center',
      justifyContent: 'space-between',
      flexWrap: 'wrap',
      flex: 'none',
      gap: '0 8px',
      borderBottom: '1px solid var(--apm-line)',
    },
    '& > header nav': { display: 'flex', flexWrap: 'wrap', alignItems: 'center', minHeight: 48 },
    '& > header nav a': {
      display: 'block',
      padding: '13px 9px 11px',
      color: 'var(--apm-muted)',
      borderBottom: '2px solid transparent',
      fontWeight: 500,
      whiteSpace: 'nowrap',
      textDecoration: 'none',
      lineHeight: '20px',
    },
    '& > header nav a:hover': { background: 'var(--apm-hover)' },
    '& > header nav [aria-current]': { borderColor: 'var(--apm-action)', color: 'var(--apm-text)', fontWeight: 600 },
    '& > header nav b': {
      marginLeft: 5,
      color: 'var(--apm-hot)',
      background: color.alpha(c.error.main, 0.12),
      fontSize: 12,
      padding: '1px 5px',
      borderRadius: 4,
    },
    '& .apm-content input:not([type=checkbox],[type=radio]), & .apm-content textarea, & .apm-content div:has(> span > input#service)':
      {
        borderColor: 'var(--apm-edge)',
        '&::placeholder': { color: 'var(--apm-muted)', opacity: 1 },
        '&:focus-within': { borderColor: 'var(--apm-action)' },
      },
    '& .apm-actions': { minHeight: 36, fontSize: 13 },
    '& .apm-actions > button': { background: 'transparent', boxShadow: 'none', border: 0 },
    '& .apm-actions > button:hover': { background: 'var(--apm-hover)' },
    '& .apm-actions > button[data-field-action=true]': { background: c.primary.main, color: c.primary.contrastText },
    '& .field-line [role=button]': { cursor: 'pointer' },
    '& .field-line [role=button]:hover, & .field-line [aria-pressed=true]': {
      background: 'var(--apm-selected)',
      color: 'var(--apm-action)',
    },
    '& .apm-controls': {
      marginLeft: 'auto',
      display: 'flex',
      alignItems: 'center',
      justifyContent: 'flex-end',
      flexWrap: 'wrap',
      gap: 8,
      paddingBlock: 4,
      maxWidth: '100%',
    },
    '& .apm-content': {
      minHeight: 0,
      flex: 1,
      overflow: 'auto',
      display: 'flex',
      flexDirection: 'column',
      scrollbarWidth: 'thin',
    },
    '& .apm-content > *': { flexShrink: 0 },
    '& .apm-content > .apm-fill': { flex: '1 1 0', minHeight: 180 },
    '& .apm-flex': { display: 'flex', alignItems: 'center', gap: 8, flexWrap: 'wrap' },
    '& .apm-note': { color: 'var(--apm-muted)', fontSize: 12, lineHeight: '16px' },
    '& .apm-title': { fontSize: 16, lineHeight: '22px', fontWeight: 600, margin: 0, overflowWrap: 'anywhere' },
    '& .apm-push': { marginLeft: 'auto' },
    '& .apm-link': {
      background: 'none',
      border: 0,
      padding: 0,
      color: 'var(--apm-action)',
      fontSize: 13,
      cursor: 'pointer',
    },
    '& .apm-link:hover': { textDecoration: 'underline' },
    '& .apm-sr': { position: 'absolute', width: 1, height: 1, overflow: 'hidden', clipPath: 'inset(50%)' },
    '& :focus-visible': { outline: '2px solid var(--apm-action)', outlineOffset: -2 },
    '@container (max-width: 650px)': {
      '& > header nav': { width: '100%', justifyContent: 'space-between', minHeight: 44 },
      '& > header nav a': { padding: '11px 3px', fontSize: 12 },
      '& > header nav a span': { display: 'none' },
      '& .apm-actions': { gap: 4, fontSize: 12 },
      '& .apm-actions > button': { fontSize: 12, paddingInline: 3 },
      '& .apm-controls': { gap: 4 },
    },
    '@media (max-width: 700px)': { paddingInline: 8 },
  });
}
