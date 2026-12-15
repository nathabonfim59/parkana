import { SaveButton } from './Saved';
import { useBuilder } from './RegexBuilder';
import { DrawerBody } from '../components/Shell';
import { AlertButton } from '../components/AlertButton';
import React, { useState, useMemo } from 'react';
import { AbsoluteTimeRange, FieldType, TimeRange } from '@grafana/data';
import { config, locationService, usePluginComponent } from '@grafana/runtime';
import { Panel } from '@grafana/schema';
import { Alert, Button, EmptyState, Drawer, Input, Dropdown, Menu, Modal, Text, TextArea } from '@grafana/ui';
import { Results, reason } from '../client';
import { LabelPicker } from '../components/LabelPicker';
import { RawLines, useRawLines, useWidth } from '../components/EventList';
import { RateStrip } from '../components/RateStrip';
import { LogResults } from '../components/LogDrawer';
import { TimeSeriesPanel } from '../components/panels';
import { metrics } from '../metrics';
import { format, explore, timeParams } from '../navigation';
import { quoteLogQL, Settings } from '../queries';
import { Memory, classify, compile, Filters, navigate, startRegex } from '../search';

interface Props {
  builder?: boolean;
  memory?: Memory;
  settings: Settings;
  zone: string;
  range: TimeRange;
  expr: string;
  applied: Filters;
  result?: Results;
  onZoom: (range: AbsoluteTimeRange) => void;
  refresh: () => void;
}

function MoreActions({
  zone,
  uid,
  expr,
  metric,
  range,
  disabled,
  lines,
  togglePlot,
  builder,
  switchBuilder,
}: {
  zone: string;
  uid: string;
  expr: string;
  metric: boolean;
  range: TimeRange;
  disabled: boolean;
  togglePlot?: () => void;
  builder: boolean;
  switchBuilder: () => void;
  lines: ReturnType<typeof useRawLines>;
}) {
  const { component: Form, isLoading } = usePluginComponent<{
    onClose: () => void;
    timeRange: TimeRange;
    buildPanel: () => Panel;
  }>('grafana/add-to-dashboard-form/v1');
  const [logql, display] = useState(false);
  const [show, set] = useState(false);
  const [copied, setCopied] = useState(false);
  const user = config.bootData.user;
  const dashboard =
    classify(expr) !== 'unknown' &&
    user.orgRole !== 'Viewer' &&
    (user.permissions?.['dashboards:create'] || user.permissions?.['dashboards:write']);
  const datasource = { uid, type: 'loki' };
  const target = { refId: 'A', expr, datasource, queryType: 'range' };
  return (
    <>
      <Dropdown
        overlay={
          <Menu>
            {togglePlot && <Menu.Item label="Toggle logs per minute" onClick={togglePlot} />}
            {!metric && !builder && <RawLines {...lines} />}
            <Menu.Item label="Show LogQL" onClick={() => display(true)} />
            <Menu.Item
              label={builder ? 'Exit Regex builder' : 'Regex builder'}
              onClick={metric ? () => startRegex(range, zone) : switchBuilder}
            />
            <Menu.Item
              label="Copy LogQL"
              onClick={async () => {
                await navigator.clipboard.writeText(expr);
                setCopied(true);
              }}
            />
            {config.exploreEnabled && (
              <Menu.Item label="Open in Explore" url={explore(uid, range, { expr, queryType: 'range' }, zone)} />
            )}
            {dashboard && (
              <Menu.Item label="Add to dashboard" disabled={disabled || isLoading || !Form} onClick={() => set(true)} />
            )}
          </Menu>
        }
      >
        <Button variant="secondary" icon="angle-down" onClick={() => setCopied(false)}>
          More
        </Button>
      </Dropdown>
      {logql && (
        <Modal title="LogQL" isOpen onDismiss={() => display(false)}>
          <pre style={{ whiteSpace: 'pre-wrap', overflowWrap: 'anywhere' }}>{expr}</pre>
        </Modal>
      )}
      {copied && <Text>Copied</Text>}
      {show && Form && (
        <Form
          onClose={() => set(false)}
          timeRange={range}
          buildPanel={() => ({
            type: metric ? 'timeseries' : 'logs',
            title: 'Parkana logs',
            datasource,
            targets: [target],
          })}
        />
      )}
    </>
  );
}

// Hide only for an explicit equality in the stream selector. Ignore the
// pipeline and never infer a single service from the first page of matches.
export function exactService(expr: string, label: string) {
  const selector = expr.replace(/"(?:[^"\\]|\\.)+"|\x60[^\x60]+\x60/g, '"#"').match(/^\s*\{([^{}]+)\}/)?.[1];
  return !!selector?.split(',').some((m) => m.replace(/\s/g, '') === label + '="#"');
}

export function Logs({
  builder = false,
  memory,
  settings,
  zone,
  range,
  applied,
  result,
  expr,
  onZoom,
  refresh,
}: Props) {
  const [mode, setMode] = useState(builder);
  const lines = useRawLines();
  const { ref, width } = useWidth<HTMLFormElement>();
  const small = !!width && width < 860;
  const [open, setOpen] = useState(false);
  const [lineFilter, markLine] = useState(false);
  const [confirmReset, confirm] = useState(false);
  const [mobilePlot, setMobilePlot] = useState(false);
  const [plot, showPlot] = useState(true);
  const [draft, setDraft] = useState(applied);
  const [raw, setRaw] = useState(!!applied.raw);
  const [more, setMore] = useState(!!applied.key);
  const [warning, warn] = useState('');

  const panels = result?.panels;
  const count = panels?.latest?.series.reduce((n, f) => n + f.length, 0) ?? 0;
  const total = panels?.total?.series[0]?.fields.find((f) => f.type === FieldType.number)?.values[0];
  const type = classify(expr);
  let dirty = true;
  try {
    dirty = compile(settings, { ...draft, raw: raw ? draft.raw : '' }) !== expr || !!(raw && !draft.raw.trim());
  } catch {
    /* Incomplete field names are edits. */
  }
  const graph = useMemo(
    () => (result && result.panels.levels ? metrics(result, settings) : undefined),
    [result, settings]
  );
  const building = mode && type === 'logs';
  const fields = useBuilder({
    enabled: building,
    memory,
    settings,
    zone,
    range,
    data: panels?.latest,
    scope: expr,
    dirty,
  });
  function change(update: Partial<Filters>) {
    confirm(false);
    setDraft({ ...draft, ...update });
    warn('');
  }
  function apply(event: React.SyntheticEvent) {
    event.preventDefault();
    setOpen(false);
    try {
      if (!dirty && !(raw && !applied.raw)) {
        refresh();
        return;
      }
      if (raw && !draft.raw.trim()) {
        throw new Error('Enter a LogQL expression.');
      }
      const value = { ...draft, raw: raw ? draft.raw : '' };
      compile(settings, value);
      const params = timeParams(range.raw, zone);
      const interval = locationService.getSearch().get('refresh');
      if (interval) {
        params.set('refresh', interval);
      }
      if (!raw) {
        for (const name of value.services) {
          if (name) {
            params.append('service', name);
          }
        }
        for (const key of ['level', 'contains', 'key', 'value'] as const) {
          if (value[key]) {
            params.set(key, value[key]);
          }
        }
      }
      navigate(building ? 'regex' : 'logs', params, {
        builder: building ? fields.saved : undefined,
        saved: memory?.saved,
        expr: raw ? draft.raw : undefined,
        private: raw && (lineFilter || memory?.private),
      });
    } catch (error) {
      warn(reason(error));
    }
  }
  function filter(key: string, value: string, exclude: boolean) {
    if (key && !/^[A-Za-z_][A-Za-z0-9_]*$/.test(key)) {
      warn('This field cannot be used as a LogQL identifier.');
      return;
    }
    const suffix = key ? ' | ' + key + (exclude ? '!=' : '=') : exclude ? ' != ' : ' |= ';
    try {
      change({ raw: (raw ? draft.raw : compile(settings, { ...draft, raw: '' })) + suffix + quoteLogQL(value) });
      if (!key) {
        markLine(true);
      }
      setRaw(true);
    } catch (error) {
      warn(reason(error));
    }
  }
  const query = fields.query
    ? { ...fields.query, filters: applied }
    : { expr, filters: applied, named: memory?.named, samples: memory?.saved?.samples };
  const source = settings.datasourceUid;
  const options = (
    <>
      <div style={{ display: 'flex', gap: 2 }}>
        {['Filters', 'LogQL'].map((name, i) => (
          <Button
            key={name}
            type="button"
            variant="secondary"
            fill={raw === !!i ? 'solid' : 'text'}
            aria-pressed={raw === !!i}
            onClick={() => {
              if (raw === !!i) {
                return;
              }
              try {
                if (raw && draft.raw.trim() !== compile(settings, { ...draft, raw: '' }) && !confirmReset) {
                  confirm(true);
                  return;
                }
                change({ raw: raw ? '' : compile(settings, draft) });
                setRaw(!raw);
                confirm(false);
              } catch (e) {
                warn(reason(e));
              }
            }}
          >
            {name}
          </Button>
        ))}
      </div>
      {confirmReset && (
        <span role="status">Switching to filters will discard the LogQL edit. Choose Filters again to continue.</span>
      )}
      {raw ? (
        <div style={{ flex: '1 1 300px', width: '100%' }}>
          <TextArea
            id="expr"
            aria-label="LogQL"
            rows={Math.min(
              8,
              draft.raw
                .split('\n')
                .reduce(
                  (n, line) => n + Math.max(1, Math.ceil(line.length / Math.max(30, Math.floor((width - 300) / 8)))),
                  0
                )
            )}
            value={draft.raw}
            onChange={(e) => change({ raw: e.currentTarget.value })}
            onKeyDown={(e) => {
              if (e.key === 'Enter' && !e.shiftKey) {
                apply(e);
              }
            }}
          />
        </div>
      ) : (
        <>
          <label
            htmlFor="service"
            style={{ position: 'absolute', clipPath: 'inset(50%)', width: 1, height: 1, overflow: 'hidden' }}
          >
            Service
          </label>
          <LabelPicker
            multiple
            settings={settings}
            range={range}
            value={draft.services}
            onChange={(services) => change({ services })}
          />
          <LabelPicker
            level
            settings={settings}
            range={range}
            value={draft.level}
            onChange={(level) => change({ level })}
          />
          {!more && (
            <Button variant="secondary" fill="text" type="button" onClick={() => setMore(true)}>
              {building ? 'Filter by field' : '+ Field'}
            </Button>
          )}
        </>
      )}
    </>
  );
  const field = !raw && more && (
    <div className="apm-flex" style={{ flexBasis: '100%' }}>
      <Input
        id="field"
        width={18}
        aria-label="Field"
        placeholder="Field"
        value={draft.key}
        onChange={(e) => change({ key: e.currentTarget.value })}
      />
      <span>=</span>
      <Input
        id="equals"
        width={20}
        aria-label="Equals"
        placeholder="Equals"
        value={draft.value}
        onChange={(e) => change({ value: e.currentTarget.value })}
      />
      <Button
        variant="secondary"
        fill="text"
        type="button"
        onClick={() => {
          change({ key: '', value: '' });
          setMore(false);
        }}
      >
        Remove field
      </Button>
    </div>
  );
  return (
    <>
      {locationService.getSearch().get('raw') === 'long' && (
        <Alert
          severity="warning"
          title="This query exceeds the 6 KB link limit. Copy the LogQL before leaving or reloading."
        />
      )}
      <form ref={ref} className="apm-flex" style={{ paddingBlock: 6 }} onSubmit={apply}>
        {small ? (
          <>
            <Button
              variant="secondary"
              type="button"
              aria-label="Filters"
              style={{ maxWidth: '40%', overflow: 'hidden' }}
              onClick={() => setOpen(true)}
            >
              {raw ? 'LogQL' : draft.services.length === 1 ? draft.services[0] : 'Filters'}
            </Button>
            {open && (
              <Drawer title="Filters" onClose={() => setOpen(false)}>
                <DrawerBody>
                  <div className="apm-flex">
                    {options}
                    {field}
                    <Button onClick={() => setOpen(false)}>Done</Button>
                  </div>
                </DrawerBody>
              </Drawer>
            )}
          </>
        ) : (
          options
        )}
        {!raw && (
          <div style={{ flex: '1 1 90px' }}>
            <Input
              id="contains"
              aria-label="Contains text"
              placeholder="Contains text"
              value={draft.contains}
              onChange={(e) => change({ contains: e.currentTarget.value })}
            />
          </div>
        )}
        <Button type="submit" variant={building ? 'secondary' : 'primary'}>
          Run query
        </Button>
        {!small && field}
      </form>
      {warning && <Alert title={warning} severity="warning" />}
      {building && fields.controls}
      {dirty && <Text color="warning">Filters changed. Run the query to update the results.</Text>}
      {expr && (
        <div className="apm-flex apm-actions">
          {building && fields.actions}
          {panels?.latest && !fields.actions && (
            <>
              <strong>
                {memory?.alert ? 'Found now · ' : ''}
                {count >= 150 ? 'Newest ' : ''}
                {count}
                {Number.isFinite(total) ? ' of ' + Number(total).toLocaleString() : count === 1 ? ' match' : ' matches'}
              </strong>
              {count >= 150 && !small && <span className="apm-note">Older lines may exist</span>}
            </>
          )}
          <span className="apm-push" />
          {type !== 'unknown' && (!building || fields.query) && (
            <>
              <SaveButton settings={settings} query={query} original={memory?.saved} disabled={dirty || !result} />
              <AlertButton
                field={fields.field}
                settings={settings}
                zone={zone}
                query={query}
                disabled={dirty || !result}
              />
            </>
          )}
          <MoreActions
            builder={building}
            switchBuilder={() => setMode(!mode)}
            zone={zone}
            uid={source}
            expr={query.expr}
            metric={type === 'metric'}
            range={range}
            disabled={dirty || !result || (building && fields.blocked)}
            togglePlot={
              small && graph?.levelSeries.length
                ? () => {
                    setMobilePlot(!mobilePlot);
                    showPlot(true);
                  }
                : undefined
            }
            lines={lines}
          />
        </div>
      )}
      {building && fields.details}
      {panels?.metric && panels.metric.series.length === 0 && (
        <EmptyState hideImage variant="not-found" message="No metric samples in this range." />
      )}
      {panels?.metric && panels.metric.series.length > 0 && (
        <TimeSeriesPanel
          title="Query result"
          height={360}
          timeZone={zone}
          data={panels.metric}
          onChangeTimeRange={onZoom}
        />
      )}
      {!building && result && graph && graph.levelSeries.length > 0 && (!small || mobilePlot) && (
        <div className="apm-flex apm-note" style={{ minHeight: 40 }}>
          <button className="apm-link" aria-expanded={plot} onClick={() => showPlot(!plot)}>
            {plot ? '⌄' : '›'} Logs/min
          </button>
          {plot && (
            <>
              <span>{format(range.from.valueOf(), zone).slice(11, 16)}</span>
              <RateStrip
                label="Matching logs per minute"
                times={graph.times}
                zone={zone}
                values={graph.levelSeries[0].fields[1].values}
                cutoff={result.fetched - settings.uploadDelay * 60000}
                step={result.step}
                onZoom={onZoom}
              />
              <span>{format(range.to.valueOf(), zone).slice(11, 16)}</span>
            </>
          )}
        </div>
      )}
      {panels?.latest && (
        <LogResults
          fields={building ? fields.reader : undefined}
          pick={building ? fields.reader.add : undefined}
          title="Logs"
          raw={lines.raw}
          single={applied.raw ? exactService(expr, settings.serviceLabel) : applied.services.length === 1}
          zone={zone}
          settings={settings}
          expr={expr}
          onZoom={onZoom}
          data={panels.latest}
          onFilter={filter}
        />
      )}
      {panels?.latest && !count && (
        <EmptyState
          message="No lines matched these filters."
          variant="not-found"
          hideImage
          button={<Button onClick={() => navigate('logs', timeParams(range.raw, zone))}>Clear filters</Button>}
        />
      )}
    </>
  );
}
