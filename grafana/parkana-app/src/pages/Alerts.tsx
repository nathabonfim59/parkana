import React, { useEffect, useState, useRef } from 'react';
import { config, getBackendSrv } from '@grafana/runtime';
import { css } from '@emotion/css';
import { TimeRange } from '@grafana/data';
import { Alert, Button, Dropdown, Menu, EmptyState, Icon, LoadingPlaceholder, Tooltip } from '@grafana/ui';
import { evaluation, measuredValue, Notification, StoredRule } from '../alerts';
import { Refresh, Shell, useRuleList } from '../components/Shell';
import { reason, Rule } from '../client';
import { format, displayZone } from '../navigation';
import { Settings } from '../queries';
import { canWrite } from '../saved';
import { Investigation, navigate, countLogs } from '../search';

export function ruleUrl(uid: string) {
  return config.appSubUrl + '/alerting/grafana/' + encodeURIComponent(uid) + '/view';
}
function inspect(alert: Investigation, zone: string, extra = 0) {
  const params = new URLSearchParams({
    from: String(alert.from - extra),
    to: String(alert.to + extra),
    timezone: zone,
  });
  navigate('logs', params, { alert, expr: alert.expr, private: true });
}
export function FiringSince({
  activeAt,
  now,
  zone,
  multiple,
}: {
  activeAt?: string;
  now: number;
  zone: string;
  multiple?: boolean;
}) {
  const at = Date.parse(activeAt ?? '');
  const minutes = Math.floor((now - at) / 60000);
  const duration =
    minutes < 1
      ? 'less than 1 min'
      : minutes < 60
        ? minutes + ' min'
        : Math.floor(minutes / 60) + ' h ' + (minutes % 60) + ' min';
  const label = minutes >= 0 ? 'Firing for ' + duration : 'Firing';
  const badge = (
    <span
      tabIndex={0}
      style={{
        display: 'inline-flex',
        alignItems: 'center',
        gap: 4,
        color: 'var(--apm-hot)',
        whiteSpace: 'nowrap',
        fontWeight: 600,
        fontSize: 12,
      }}
    >
      <Icon name="bell" size="sm" />
      {label}
    </span>
  );
  return minutes >= 0 ? (
    <Tooltip
      content={
        (multiple ? 'Earliest firing instance active since ' : 'Active since ') +
        format(at, zone) +
        ' ' +
        displayZone(zone)
      }
    >
      {badge}
    </Tooltip>
  ) : (
    badge
  );
}

export function EvaluationBanner({ alert, zone, range }: { alert: Investigation; zone: string; range: TimeRange }) {
  const exact = range.from.valueOf() === alert.from && range.to.valueOf() === alert.to;
  return (
    <div
      style={{ borderLeft: '3px solid var(--apm-hot)', background: 'var(--apm-sub)', padding: '8px 12px' }}
      className="apm-flex"
    >
      <div style={{ flex: '1 1 280px', overflowWrap: 'anywhere' }}>
        <strong>{alert.title}</strong>
        <div className="apm-note">
          Evaluated {format(Date.parse(alert.when), zone)} {displayZone(zone)} ·{' '}
          {alert.value === undefined ? 'Value unavailable' : 'Value ' + alert.value + (alert.lineCount ? ' lines' : '')}{' '}
          · Limit {alert.threshold}
        </div>
        {!exact && <div className="apm-note">Showing a different interval from the evaluation.</div>}
      </div>
      <button className="apm-link" onClick={() => inspect(alert, zone, exact ? 300000 : 0)}>
        {exact ? 'Widen ±5 min' : 'Restore evaluated window'}
      </button>
      <button
        className="apm-link"
        onClick={() =>
          navigate('alerts', new URLSearchParams({ timezone: zone }), { focusRule: alert.focus ?? alert.uid })
        }
      >
        Back to alerts
      </button>
      <a className="apm-link" href={ruleUrl(alert.uid)}>
        View rule in Grafana
      </a>
    </div>
  );
}
function notifications() {
  return getBackendSrv().get<Notification[]>(
    '/api/alertmanager/grafana/api/v2/alerts',
    { filter: 'parkana_apm=true' },
    undefined,
    { showErrorAlert: false }
  );
}
export async function openEvidence(
  settings: Settings,
  zone: string,
  uid: string,
  title: string,
  when: string,
  labels: Record<string, string>,
  active?: Notification[],
  focus?: string
) {
  const [stored, values] = await Promise.all([
    getBackendSrv().get<StoredRule>('/api/ruler/grafana/api/v1/rule/' + encodeURIComponent(uid)),
    active ?? notifications().catch(() => []),
  ]);
  const window = evaluation(stored, settings.datasourceUid, when, labels);
  if (!window) {
    throw new Error('Cannot reconstruct this evaluation. View the rule in Grafana.');
  }
  const minutes = (window.to - window.from) / 60000;
  const lineCount =
    stored.grafana_alert.data.find((item) => item.refId === 'A')?.model.expr === countLogs(window.expr, minutes + 'm');
  inspect({ ...window, title, uid, when, focus, lineCount, value: measuredValue(values, uid, labels) }, zone);
}

const listStyle = css({
  overflow: 'auto',
  '& .rule-grid': {
    display: 'grid',
    gap: 12,
    alignItems: 'center',
    gridTemplateColumns: '176px minmax(165px,1fr) 106px 150px 228px',
    minHeight: 64,
    padding: '8px',
    borderBottom: '1px solid var(--apm-line)',
    fontSize: 13,
  },
  '& .rule-grid > div': { overflowWrap: 'anywhere' },
  '& .rule-name': {
    fontSize: 14,
    fontWeight: 500,
    display: '-webkit-box',
    WebkitLineClamp: 2,
    WebkitBoxOrient: 'vertical',
    overflow: 'hidden',
  },
  '& .rule-head': { position: 'sticky', top: 0, zIndex: 1, minHeight: 32, background: 'var(--apm-sub)', fontSize: 12 },
  '& .rule-grid:not(.rule-head):hover': { background: 'var(--apm-hover)' },
  '& .rule-actions': { display: 'flex', justifyContent: 'end', alignItems: 'center', gap: 4 },
  '@container (max-width: 930px)': {
    '& .rule-grid': { gridTemplateColumns: '1fr auto', gap: '6px 10px', padding: '12px 4px' },
    '& .rule-head': { display: 'none' },
    '& .rule-info': { gridColumn: '1/-1', gridRow: 2 },
    '& .rule-time': { gridColumn: '1/-1', gridRow: 3 },
    '& .rule-actions': { gridColumn: '1/-1', justifyContent: 'start' },
    '& .rule-value': { textAlign: 'right' },
  },
});
type Instance = NonNullable<Rule['alerts']>[number];

function rowsFor(rule: Rule) {
  const states =
    rule.alerts?.filter((instance) => ['alerting', 'firing', 'pending'].includes(instance.state.toLowerCase())) ?? [];
  const instances: Array<Instance | undefined> = states.length ? states : [undefined];
  return instances.map((instance) => {
    const firing = !rule.isPaused && rule.state === 'firing' && instance?.state.toLowerCase() !== 'pending';
    const labels = instance?.labels ?? rule.labels;
    const actionable = !!(firing && rule.uid && rule.labels?.parkana_apm === 'true' && rule.lastEvaluation && labels);
    return { rule, instance, firing, actionable, labels };
  });
}
type Entry = ReturnType<typeof rowsFor>[number];

// The rules list has the saved condition, not Grafana’s full evaluator.
// Verify against the current rule before following any evidence link.
function savedLimit(rule: Rule) {
  try {
    const context = JSON.parse(rule.annotations?.__parkana_context__ ?? 'null');
    if (rule.query && context?.metric === rule.query && Number.isFinite(context.threshold)) {
      return context.threshold as number;
    }
  } catch {
    // Missing or edited annotations cannot supply the limit.
  }
  return undefined;
}

function RuleRow({
  entry,
  primary,
  active,
  settings,
  zone,
  now,
  focusKey,
  restore,
}: {
  entry: Entry;
  primary: boolean;
  active?: Notification[];
  settings: Settings;
  zone: string;
  now: number;
  focusKey: string;
  restore: boolean;
}) {
  const [problem, fail] = useState('');
  const [busy, load] = useState(false);
  const { rule, instance, firing, labels, actionable } = entry;
  const { name, uid, lastEvaluation: when } = rule;
  const evaluated = when && Number.isFinite(Date.parse(when)) ? format(Date.parse(when), zone) : '';
  const today = evaluated && evaluated.slice(0, 10) === format(now, zone).slice(0, 10);
  const value = firing && uid && labels && active ? measuredValue(active, uid, labels) : undefined;
  const limit = firing ? savedLimit(rule) : undefined;
  const status = rule.isPaused
    ? 'Paused'
    : instance?.state.toLowerCase() === 'pending'
      ? 'Pending'
      : rule.state === 'inactive'
        ? 'Normal'
        : rule.state;
  const group = Object.entries(labels ?? {})
    .filter(([k]) => !k.startsWith('__') && !['grafana_folder', 'alertname', 'parkana_apm'].includes(k))
    .map(([k, v]) => (k === settings.serviceLabel ? v : k + '=' + v))
    .join(' · ');
  const ref = useRef<HTMLDivElement>(null);
  useEffect(() => {
    if (restore) {
      ref.current?.focus();
    }
  }, [restore]);
  async function open() {
    if (!uid || !when || !labels || !actionable || busy) {
      return;
    }
    load(true);
    fail('');
    try {
      await openEvidence(settings, zone, uid, name, when, labels, active, focusKey);
    } catch (e) {
      fail(reason(e));
    } finally {
      load(false);
    }
  }
  return (
    <>
      <div
        className="rule-grid"
        role="row"
        ref={ref}
        tabIndex={0}
        onKeyDown={(e) => {
          if (e.target !== e.currentTarget) {
            return;
          }
          if (e.key === 'Enter') {
            e.preventDefault();
            e.currentTarget.querySelector<HTMLButtonElement>('button')?.click();
          }
          if (e.key === 'ArrowUp' || e.key === 'ArrowDown') {
            e.preventDefault();
            const rows = Array.from(
              e.currentTarget.parentElement!.querySelectorAll<HTMLElement>('[role=row][tabindex]')
            );
            rows[rows.indexOf(e.currentTarget) + (e.key === 'ArrowDown' ? 1 : -1)]?.focus();
          }
        }}
      >
        <div role="cell">
          {firing ? (
            <FiringSince now={now} activeAt={instance?.activeAt} zone={zone} />
          ) : (
            <span className="apm-note">{status}</span>
          )}
        </div>
        <div role="cell" className="rule-info">
          <span className="rule-name" title={name}>
            {name}
          </span>
          {group && <div className="apm-note">{group}</div>}
          {rule.health && rule.health !== 'ok' && (
            <div style={{ color: 'var(--apm-warn)' }}>Rule health · {rule.health}</div>
          )}
        </div>
        <div role="cell" className="rule-value">
          {firing && (
            <>
              <strong>{value ?? 'Unavailable'}</strong>
              {limit !== undefined && <div className="apm-note">Limit {limit}</div>}
            </>
          )}
        </div>
        <div role="cell" className="rule-time apm-note">
          {evaluated && (
            <span title={evaluated + ' ' + displayZone(zone)}>
              Evaluated {today ? evaluated.slice(11) : evaluated} {displayZone(zone)}
            </span>
          )}
        </div>
        <div role="cell" className="rule-actions">
          {actionable && (
            <Button
              size="sm"
              disabled={busy}
              variant={primary ? 'primary' : 'secondary'}
              fill={primary ? 'solid' : 'text'}
              onClick={open}
            >
              View matching logs
            </Button>
          )}
          {uid && (
            <Dropdown
              overlay={
                <Menu>
                  <Menu.Item label="View rule in Grafana" url={ruleUrl(uid)} />
                  {canWrite('alert.rules:write') && (
                    <Menu.Item label="Edit" url={config.appSubUrl + '/alerting/' + encodeURIComponent(uid) + '/edit'} />
                  )}
                  {firing && canWrite('alert.silences:create') && (
                    <Menu.Item
                      label="Silence"
                      url={
                        config.appSubUrl +
                        '/alerting/silence/new?' +
                        new URLSearchParams({ alertmanager: 'grafana', matcher: '__alert_rule_uid__=' + uid })
                      }
                    />
                  )}
                </Menu>
              }
            >
              <Button size="sm" fill="text" variant="secondary" aria-label={'More for ' + name}>
                More <Icon name="angle-down" />
              </Button>
            </Dropdown>
          )}
        </div>
      </div>
      {problem && uid && (
        <div role="status" style={{ padding: 8, color: 'var(--apm-warn)' }}>
          {problem}{' '}
          <a href={ruleUrl(uid)} className="apm-link">
            View rule in Grafana
          </a>
        </div>
      )}
    </>
  );
}

export function AlertsPage({ settings, zone, focusRule }: { settings: Settings; zone: string; focusRule?: string }) {
  const { rules, problem: error, loading, reload, cancel, fetched } = useRuleList();
  const [active, instances] = useState<{ rules: Rule[]; values: Notification[] }>();
  useEffect(() => {
    let current = true;
    if (rules?.some((r) => r.state === 'firing')) {
      notifications()
        .then((values) => {
          if (current) {
            instances({ rules, values });
          }
        })
        .catch(() => {});
    }
    return () => {
      current = false;
    };
  }, [rules]);

  const rows = (rules ?? []).flatMap(rowsFor).sort((a, b) => Number(b.firing) - Number(a.firing));
  const lead = rows.find((row) => row.actionable);
  return (
    <Shell route="alerts" controls={<Refresh refresh={reload} busy={loading} cancel={cancel} />}>
      <div className="apm-flex" style={{ paddingBlock: 10 }}>
        <h1 className="apm-title">{rules ? rules.filter((r) => r.state === 'firing').length + ' firing' : 'Alerts'}</h1>
        {!!rules && (
          <span className="apm-note">
            {rules.length} {rules.length === 1 ? 'rule' : 'rules'}
          </span>
        )}
        {canWrite('alert.rules:create') && (
          <Button
            variant="secondary"
            size="sm"
            className="apm-push"
            onClick={() => navigate('logs', new URLSearchParams({ timezone: zone }))}
          >
            Choose logs for an alert
          </Button>
        )}
      </div>
      {error && (
        <Alert title={'Alert status unavailable. ' + error} severity="warning">
          {fetched && 'Last updated ' + format(fetched, zone) + ' ' + displayZone(zone) + ' '}
          <Button variant="secondary" size="sm" onClick={reload}>
            Retry
          </Button>
        </Alert>
      )}
      {!error && loading && !rules && <LoadingPlaceholder text="Loading alerts…" />}
      {rules?.length === 0 && (
        <EmptyState hideImage variant="not-found" message="No alert rules on this data source." />
      )}
      {rows.length > 0 && (
        <div role="table" aria-label="Alert rules" className={listStyle + ' apm-fill'}>
          <div role="row" className="rule-grid rule-head apm-note">
            {['Status', 'Rule and service', 'Value', 'Evaluation', 'Actions'].map((label) => (
              <span role="columnheader" style={{ textAlign: label === 'Actions' ? 'right' : 'left' }} key={label}>
                {label}
              </span>
            ))}
          </div>
          {rows.map((entry, i) => {
            const key = entry.rule.uid ?? entry.rule.name;
            const focusKey = key + ':' + JSON.stringify(entry.labels);
            return (
              <RuleRow
                key={focusKey}
                entry={entry}
                primary={entry === lead}
                active={active?.rules === rules ? active?.values : undefined}
                now={fetched ?? NaN}
                zone={zone}
                settings={settings}
                focusKey={focusKey}
                restore={
                  focusRule === focusKey || (focusRule === key && rows.findIndex((r) => r.rule.uid === key) === i)
                }
              />
            );
          })}
        </div>
      )}
    </Shell>
  );
}
