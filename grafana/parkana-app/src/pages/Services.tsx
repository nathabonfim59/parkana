import React, { useMemo, useState } from 'react';
import { AbsoluteTimeRange, LoadingState } from '@grafana/data';
import { config, locationService } from '@grafana/runtime';
import { Alert, Button, EmptyState, Input, LinkButton, Icon, Tooltip, Dropdown, Menu, useTheme2 } from '@grafana/ui';
import { css } from '@emotion/css';
import { FiringSince, openEvidence, ruleUrl } from './Alerts';
import { RateStrip } from '../components/RateStrip';
import { Firing, reason, Results } from '../client';
import { LogResults } from '../components/LogDrawer';
import { openLogs } from '../search';
import { PanelSyncGroup, TimeSeriesPanel } from '../components/panels';
import { metrics, ServiceRow } from '../metrics';
import { base, explore, timeParams, format, displayZone } from '../navigation';
import { queries, Settings } from '../queries';

interface Props {
  result: Results;
  settings: Settings;
  service?: string;
  onZoom: (bounds: AbsoluteTimeRange) => void;
}

type Instance = Firing[number];

const chartGap = 16;
const chartGrid = css({
  display: 'grid',
  gridTemplateColumns: 'minmax(0, 1fr)',
  minWidth: 0,
  gap: chartGap,
  '&:not(:empty)': { marginBlockStart: chartGap },
});

function Evidence({
  item,
  settings,
  zone,
  summary = false,
  review,
}: {
  item: Instance;
  settings: Settings;
  zone: string;
  summary?: boolean;
  review: () => void;
}) {
  const [problem, setProblem] = useState('');
  const [busy, setBusy] = useState(false);
  const { uid, labels, name, when } = item;
  const canOpen = uid && when && labels;
  return (
    <>
      {(canOpen || summary) && (
        <Button
          disabled={busy}
          onClick={async () => {
            if (!uid || !when || !labels) {
              review();
              return;
            }
            setBusy(true);
            try {
              await openEvidence(settings, zone, uid, name, when, labels);
            } catch (e) {
              setProblem(reason(e));
            } finally {
              setBusy(false);
            }
          }}
        >
          {summary ? 'Review ' + item.service : 'View matching logs'}
        </Button>
      )}
      {problem && <Alert severity="warning" title={problem} />}
      {uid && (!summary || problem) && (
        <a className="apm-link" href={ruleUrl(uid)}>
          View rule in Grafana
        </a>
      )}
    </>
  );
}

const fleet = css({
  minHeight: 76, // Keep the header and at least one row visible above the expanded chart.
  overflow: 'auto',
  scrollbarWidth: 'thin',
  '& .service-grid': {
    display: 'grid',
    gridTemplateColumns: 'minmax(250px,1fr) 72px 88px 82px 98px minmax(178px,24%) 16px',
    gap: 14,
    alignItems: 'center',
    textAlign: 'right',
    paddingInline: 8,
    minHeight: 40,
  },
  '& .service-head': {
    position: 'sticky',
    top: 0,
    zIndex: 2,
    background: 'var(--apm-sub)',
    minHeight: 32,
    borderBottom: '1px solid var(--apm-line)',
  },
  '& .service-head button': {
    background: 'none',
    border: 0,
    padding: 0,
    textAlign: 'inherit',
    color: 'inherit',
    cursor: 'pointer',
  },
  '& .service-grid > :first-child': { textAlign: 'left' },
  '& .service-row': { cursor: 'pointer', fontSize: 14 },
  '& .service-row:hover': { background: 'var(--apm-hover)' },
  '& .service-row:nth-child(5n+1)': { borderBottom: '1px solid var(--apm-line)' },
  '& .apm-name': { display: 'flex', alignItems: 'center', justifyContent: 'space-between', gap: 8, minWidth: 0 },
  '& .apm-name a': {
    color: 'var(--apm-text)',
    fontWeight: 500,
    overflow: 'hidden',
    whiteSpace: 'nowrap',
    textOverflow: 'ellipsis',
  },
  '@container (max-width: 920px)': {
    '& .service-grid': { gridTemplateColumns: 'minmax(180px,1fr) 70px 84px 76px 92px 16px', gap: 8 },
    '& .service-grid > :nth-child(6)': { display: 'none' },
  },
  '@container (max-width: 620px)': {
    '& .service-grid': { gridTemplateColumns: 'minmax(0,1fr) 54px 87px', gap: 6, paddingInline: 4 },
    '& .service-row': { minHeight: 44, paddingBlock: 4, fontSize: 13 },
    '& .service-grid > :is(:nth-child(3),:nth-child(4),:nth-child(7))': { display: 'none' },
    '& .apm-name': { flexWrap: 'wrap', justifyContent: 'start', gap: '2px 8px' },
    '& .apm-name a': {
      maxWidth: '100%',
      whiteSpace: 'normal',
      overflowWrap: 'anywhere',
      display: '-webkit-box',
      WebkitLineClamp: 2,
      WebkitBoxOrient: 'vertical',
    },
    '& .service-row > :nth-child(5)': { fontSize: 12 },
  },
});

const levelToggle = css({
  display: 'flex',
  alignItems: 'center',
  gap: 8,
  padding: '10px 8px',
  background: 'none',
  color: 'var(--apm-text)',
  border: 0,
  borderTop: '1px solid var(--apm-line)',
  cursor: 'pointer',
  '&:hover': { background: 'var(--apm-hover)' },
});

const columns = { name: 'Service', errors: 'Errors', share: 'Error share', rate: 'Logs/min', change: 'Change' };
type Column = keyof typeof columns;
function sortRows(rows: ServiceRow[], column: Column, desc: boolean) {
  return [...rows].sort((a, b) => {
    const x = a[column],
      y = b[column];
    if (x == null || y == null) {
      return Number(x == null) - Number(y == null);
    }
    const d = typeof x === 'string' ? x.localeCompare(String(y)) : x - Number(y);
    return (desc ? -d : d) || a.name.localeCompare(b.name);
  });
}
function compact(name: string) {
  if (name.length < 40) {
    return name;
  }
  const letters = Array.from(new Intl.Segmenter().segment(name), (s) => s.segment);
  return letters.length > 38 ? letters.slice(0, 18).join('') + '…' + letters.slice(-17).join('') : name;
}

function detail(row: ServiceRow | undefined, empty: boolean) {
  if (row?.errors === undefined) {
    return empty ? 'No logs in this range' : 'Error count unavailable';
  }
  const percent = row.share === null ? '' : ' · ' + row.share.toFixed(1) + '% of logs';
  return `${row.errors.toLocaleString()} error line${row.errors === 1 ? '' : 's'}${percent}`;
}

export function Services({ result, settings, service, onZoom }: Props) {
  const { range, timeZone, panels, rules } = result;
  const { isDark } = useTheme2();
  const [filter, setFilter] = useState('');
  const { rows, levelSeries, latency, ratio, times, halvesTimes } = useMemo(
    () => metrics(result, settings, service, isDark),
    [result, settings, service, isDark]
  );

  const [order, sort] = useState<{ key: Column; desc: boolean }>();
  const matching = rows.filter((row) => row.name.toLowerCase().includes(filter.trim().toLowerCase()));
  const visible = order ? sortRows(matching, order.key, order.desc) : matching;
  const ceiling = rows.reduce((max, r) => Math.max(max, ...r.spark.map((v) => v ?? 0)), 1);
  const firing = rules?.filter((r) => !service || r.service === service) ?? [];
  const count = new Set(firing.map((r) => r.uid ?? r.name)).size;
  const lead = firing.find((r) => r.service && r.labels && r.when && r.uid) ?? firing.find((r) => r.service);
  const changeHelp =
    'Errors per minute, second half of the range compared with the first. Complete buckets only. Shared scale 0 to ' +
    ceiling.toFixed(1) +
    ' errors/min.';
  const windows = halvesTimes
    .map((half) =>
      half.length
        ? format(half[0] - result.step, timeZone).slice(11) + ' to ' + format(half[half.length - 1], timeZone).slice(11)
        : 'No full buckets'
    )
    .join(' vs ');
  const row = rows.find((r) => r.name === service);
  const search = timeParams({ from: range.from, to: range.to }, timeZone).toString();
  const span = range.to.valueOf() - range.from.valueOf();
  const expressions = queries(settings, span, service);
  if (service) {
    expressions.latest = { ...expressions.latest, maxLines: undefined };
  }
  const data = { state: LoadingState.Done, timeRange: range };
  const chart = { height: 240, timeZone, onChangeTimeRange: onZoom };
  const link = (key: string, title = 'Open in Explore', primary = false) =>
    config.exploreEnabled && (
      <LinkButton
        size={primary ? 'md' : 'sm'}
        variant={primary ? 'primary' : 'secondary'}
        icon="compass"
        href={explore(settings.datasourceUid, range, expressions[key], timeZone)}
      >
        {title}
      </LinkButton>
    );
  const latest = panels.latest;
  const nLogs = latest?.series.reduce((n, frame) => n + frame.length, 0) ?? 0;
  const empty = !rows.length && Boolean(panels.total) && !levelSeries.length && !nLogs;

  const path = (name: string) => base + '/services/' + encodeURIComponent(name) + '?' + search;
  const title = count
    ? count + ' rule' + (count === 1 ? '' : 's') + ' firing'
    : panels.total
      ? rows.length + ' services reporting'
      : 'Service count unavailable';
  const [expanded, expand] = useState(false);
  return (
    <>
      <div className="apm-flex" style={{ paddingBlock: 8 }}>
        {service ? (
          <>
            <h2 className="apm-title">{service}</h2>
            <span>{detail(row, empty)}</span>
            <Button
              className="apm-push"
              variant={count ? 'secondary' : 'primary'}
              onClick={() => openLogs(range, timeZone, { services: [service], level: '@errors' })}
            >
              View error logs
            </Button>
            <Button fill="text" variant="secondary" onClick={() => openLogs(range, timeZone, { services: [service] })}>
              All levels
            </Button>
            {link('latest')}
          </>
        ) : (
          <>
            <h2 className="apm-title">{title}</h2>
            {!!count && panels.total && <span className="apm-note">{rows.length} services</span>}
            {lead ? (
              <Evidence
                summary
                item={lead}
                settings={settings}
                zone={timeZone}
                review={() => locationService.push(path(lead.service))}
              />
            ) : (
              !!count && <Button onClick={() => locationService.push(base + '/alerts')}>Review alerts</Button>
            )}
            <div style={{ flex: '1 1 180px', maxWidth: 260, marginLeft: 'auto' }}>
              <Input
                prefix={<Icon name="search" />}
                aria-label="Find service"
                placeholder="Find service"
                value={filter}
                onChange={(e) => setFilter(e.currentTarget.value)}
                onKeyDown={(e) => {
                  if (e.key === 'Escape') {
                    setFilter('');
                  }
                }}
              />
            </div>
            {config.exploreEnabled && (
              <Dropdown
                overlay={
                  <Menu>
                    {Object.entries({ total: 'Totals', errors: 'Errors', trend: 'Error trend' }).map(([key, label]) => (
                      <Menu.Item
                        key={key}
                        label={label}
                        url={explore(settings.datasourceUid, range, expressions[key], timeZone)}
                      />
                    ))}
                  </Menu>
                }
              >
                <Button variant="secondary" fill="text">
                  Explore <Icon name="angle-down" />
                </Button>
              </Dropdown>
            )}
          </>
        )}
      </div>
      {firing
        .filter((r) => service || !rows.some((x) => x.name === r.service))
        .map((item, i) => (
          <div
            className="apm-flex"
            key={i}
            style={{
              border: '1px solid var(--apm-line)',
              borderLeft: '3px solid var(--apm-hot)',
              borderRadius: 4,
              padding: '8px 12px',
              marginBottom: 8,
            }}
          >
            <FiringSince activeAt={item.activeAt} now={result.fetched} zone={timeZone} />
            <div>
              <strong>{item.name}</strong>
              {item.when && (
                <div className="apm-note">
                  Evaluated {format(Date.parse(item.when), timeZone)} {displayZone(timeZone)}
                </div>
              )}
            </div>
            <span className="apm-push" />
            <Evidence
              item={item}
              settings={settings}
              zone={timeZone}
              review={() => locationService.push(base + '/alerts')}
            />
          </div>
        ))}
      {empty ? (
        <EmptyState variant="not-found" message="No lines matched this time range." hideImage />
      ) : (
        <>
          {!service &&
            (visible.length ? (
              <div role="table" aria-label="Services" className={fleet} style={{ flexShrink: 1 }}>
                <div role="row" className="service-grid service-head apm-note">
                  {(Object.keys(columns) as Column[]).map((key) => {
                    const sortButton = (
                      <button onClick={() => sort({ key, desc: order?.key === key ? !order.desc : key !== 'name' })}>
                        {columns[key]}
                        {order?.key === key ? (order.desc ? ' ↓' : ' ↑') : key === 'change' ? ' ⓘ' : ''}
                      </button>
                    );
                    return (
                      <div
                        role="columnheader"
                        key={key}
                        aria-sort={order?.key === key ? (order.desc ? 'descending' : 'ascending') : 'none'}
                      >
                        {key === 'change' ? <Tooltip content={changeHelp}>{sortButton}</Tooltip> : sortButton}
                      </div>
                    );
                  })}
                  <div role="columnheader" className="apm-flex" style={{ justifyContent: 'space-between' }}>
                    <span>{format(range.from.valueOf(), timeZone).slice(11, 16)}</span>
                    <strong>Errors/min</strong>
                    {format(range.to.valueOf(), timeZone).slice(11, 16)}
                  </div>
                  <span />
                </div>
                {visible.map((r, index) => {
                  const active = firing
                    .filter((f) => f.service === r.name)
                    .sort(
                      (a, b) => (Date.parse(a.activeAt ?? '') || Infinity) - (Date.parse(b.activeAt ?? '') || Infinity)
                    )[0];
                  const why =
                    r.change === null
                      ? 'No comparison. Each half needs at least two complete buckets and traffic in every bucket.'
                      : windows;
                  return (
                    <div
                      role="row"
                      key={r.name}
                      className="service-grid service-row"
                      onClick={(e) => {
                        if (!(e.target as Element).closest('a,[role=slider]') && !window.getSelection()?.toString()) {
                          locationService.push(path(r.name));
                        }
                      }}
                      onKeyDown={(e) => {
                        if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
                          e.preventDefault();
                          e.currentTarget.parentElement
                            ?.querySelectorAll<HTMLAnchorElement>('.apm-name a')
                            [index + (e.key === 'ArrowDown' ? 1 : -1)]?.focus();
                        }
                      }}
                    >
                      <div role="cell" className="apm-name">
                        <Tooltip content={r.name}>
                          <a
                            aria-label={r.name}
                            href={config.appSubUrl + path(r.name)}
                            onClick={(e) => {
                              if (!e.ctrlKey && !e.metaKey && !e.altKey && !e.shiftKey) {
                                e.preventDefault();
                                if (!window.getSelection()?.toString()) {
                                  locationService.push(path(r.name));
                                }
                              }
                            }}
                          >
                            {compact(r.name)}
                          </a>
                        </Tooltip>
                        {active && (
                          <FiringSince
                            multiple={!!r.firing && r.firing > 1}
                            activeAt={active.activeAt}
                            now={result.fetched}
                            zone={timeZone}
                          />
                        )}
                      </div>
                      <span role="cell">{r.errors?.toLocaleString() ?? 'N/A'}</span>
                      <span role="cell">{r.share === null ? 'N/A' : r.share.toFixed(1) + '%'}</span>
                      <span role="cell">{r.rate?.toFixed(1) ?? 'N/A'}</span>
                      <Tooltip content={why}>
                        <span
                          role="cell"
                          tabIndex={0}
                          style={{
                            color: r.change !== null && r.change >= 0.05 ? 'var(--apm-hot)' : 'var(--apm-muted)',
                            fontSize: r.change === null ? 12 : undefined,
                          }}
                        >
                          {r.change === null
                            ? 'No comparison'
                            : Math.abs(r.change) < 0.05
                              ? active
                                ? 'No change'
                                : '0.0'
                              : (r.change > 0 ? '↑ ' : '↓ ') + Math.abs(r.change).toFixed(1)}
                        </span>
                      </Tooltip>
                      <div role="cell">
                        <RateStrip
                          values={r.spark}
                          times={times}
                          step={result.step}
                          zone={timeZone}
                          hot={!!active}
                          ceiling={ceiling}
                          label={r.name + ' errors per minute'}
                          cutoff={result.fetched - settings.uploadDelay * 60000}
                        />
                      </div>
                      <Icon name="angle-right" />
                    </div>
                  );
                })}
              </div>
            ) : (
              <EmptyState
                variant="not-found"
                hideImage
                message="No service has that name."
                button={<Button onClick={() => setFilter('')}>Clear filter</Button>}
              />
            ))}
          {service &&
            latest &&
            (nLogs ? (
              <LogResults
                title="Latest errors"
                data={latest}
                zone={timeZone}
                settings={settings}
                expr={expressions.latest.expr}
                onZoom={onZoom}
                single
              />
            ) : (
              <EmptyState hideImage variant="completed" message="No errors in this range." />
            ))}
          {!service && levelSeries.length > 0 && (
            <button className={levelToggle} aria-expanded={expanded} onClick={() => expand(!expanded)}>
              <Icon name={expanded ? 'angle-down' : 'angle-right'} />
              Logs by level
              <span className="apm-note">All services</span>
            </button>
          )}
          <PanelSyncGroup scope="parkana-service">
            <div className={chartGrid}>
              {(service || expanded) && levelSeries.length > 0 && (
                <TimeSeriesPanel
                  {...chart}
                  height={288}
                  title="Logs/min by level"
                  actions={link('levels')}
                  serviceDefaults={{ min: 0 }}
                  data={{ ...data, series: levelSeries }}
                />
              )}
              {service && (ratio.length > 0 || latency.length > 0) && (
                <div
                  style={{
                    display: 'grid',
                    gridTemplateColumns: 'repeat(auto-fit,minmax(min(100%,400px),1fr))',
                    gap: 'inherit',
                  }}
                >
                  {ratio.length > 0 && (
                    <TimeSeriesPanel
                      {...chart}
                      title="Errors as a share of logs"
                      actions={link('trend')}
                      serviceDefaults={{ min: 0, max: 100, unit: 'percent' }}
                      data={{ ...data, series: ratio }}
                    />
                  )}
                  {latency.length > 0 && (
                    <TimeSeriesPanel
                      {...chart}
                      title={'p95 duration · ' + settings.durationField}
                      actions={link('duration')}
                      serviceDefaults={{
                        unit:
                          settings.durationUnit ||
                          (settings.converter === 'duration_seconds'
                            ? 's'
                            : settings.durationField.endsWith('_ms')
                              ? 'ms'
                              : 'none'),
                      }}
                      data={{ ...data, series: latency }}
                    />
                  )}
                </div>
              )}
            </div>
          </PanelSyncGroup>
        </>
      )}
    </>
  );
}
