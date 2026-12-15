import React, { useEffect, useLayoutEffect, useMemo, useRef, useState } from 'react';
import { dateTime, DateTime } from '@grafana/data';
import { locationService } from '@grafana/runtime';
import {
  Drawer,
  Dropdown,
  Menu,
  Alert,
  Button,
  Checkbox,
  DateTimePicker,
  EmptyState,
  Input,
  LoadingPlaceholder,
  useTheme2,
} from '@grafana/ui';
import { reason, verifyDatasource, unconfirmed } from '../client';
import { LabelPicker } from '../components/LabelPicker';
import { LogDrawer } from '../components/LogDrawer';
import { EventList, itemsFor, Message, RawLines, useRawLines, useWidth } from '../components/EventList';
import { base, bounds, format, displayZone } from '../navigation';
import { Settings } from '../queries';
import { relatedByID, Related } from '../related';
import { absolute, identifiers, identity, reader, Row } from '../rows';
import { investigate, Memory, openLogs, saveView } from '../search';
import { Timeline, volume } from '../timeline';

interface Props {
  settings: Settings;
  zone: string;
  params: URLSearchParams;
  anchor?: Row;
  memory?: Memory;
}
export function Investigate(props: Props) {
  const { zone, params } = props;
  const [service, setService] = useState('');
  const [time, setTime] = useState<DateTime | undefined>(() => dateTime());
  const [now] = useState(Date.now);
  const pivot = Number(params.get('at'));
  const services = params.getAll('service').filter(Boolean);
  if (Number.isSafeInteger(pivot) && pivot > 0 && services.length) {
    return <WindowView {...props} pivot={pivot} services={services} />;
  }
  return (
    <form
      style={{ maxWidth: 720, marginTop: 24 }}
      onSubmit={(e) => {
        e.preventDefault();
        if (service && time) {
          investigate(service, time.valueOf(), zone);
        }
      }}
    >
      <h1 className="apm-title">Start an investigation</h1>
      <div className="apm-flex" style={{ gap: 16, marginBlock: 16 }}>
        <div>
          <label htmlFor="service">Service</label>
          <LabelPicker
            label="Service"
            settings={props.settings}
            range={absolute((time?.valueOf() ?? now) - 1800000, (time?.valueOf() ?? now) + 1800000)}
            value={service}
            onChange={setService}
          />
        </div>
        <div>
          <div style={{ marginBottom: 4 }}>Start time · {displayZone(zone)}</div>
          <DateTimePicker label="Time" date={time} onChange={setTime} timeZone={zone} showSeconds />
        </div>
      </div>
      <div className="apm-flex">
        <Button type="submit" disabled={!service || !time}>
          Open timeline
        </Button>
        <Button
          type="button"
          variant="secondary"
          fill="text"
          onClick={() => locationService.push(base + '/logs?' + new URLSearchParams({ timezone: zone }))}
        >
          Choose a line in Logs
        </Button>
      </div>
    </form>
  );
}

type Volume = Awaited<ReturnType<typeof volume>>;
type WindowProps = Props & { pivot: number; services: string[] };
function WindowView({ settings, zone, pivot, services, anchor, memory }: WindowProps) {
  const theme = useTheme2();
  const source = settings.datasourceUid + '/' + settings.serviceLabel;
  const [cached] = useState(() => (memory?.view?.source === source ? memory.view : undefined));
  const [timeline] = useState(() => cached?.timeline ?? new Timeline(pivot, services, settings.serviceLabel));
  const [loading, setLoading] = useState(true);
  const [revision, update] = useState(0);
  const [error, setError] = useState('');
  const [nearby, setNearby] = useState<Volume>();
  const [verified, verify] = useState(false);
  const [strips, setStrips] = useState<Volume>();
  const [volumeError, setVolumeError] = useState('');
  const [trace, setTrace] = useState<Related>();
  const [wider, widen] = useState(false);
  const [selected, select] = useState<Row | undefined>(cached?.selected);
  const [name, setName] = useState('');
  const [filter, filterBy] = useState(cached?.filter ?? '');
  const [hideInfo, hide] = useState(cached?.hideInfo ?? false);
  const [onlyTrace, restrict] = useState(cached?.onlyTrace ?? false);
  const [started] = useState(Date.now);
  const [retry, restart] = useState(0);
  const active = useRef<AbortController | null>(null);
  const { ref, width } = useWidth<HTMLDivElement>();
  const phone = !!width && width < 920;
  const mode = useRawLines();
  const [drawer, showDrawer] = useState<'services' | 'add'>();
  const [jump, center] = useState(cached ? 0 : 1);
  const scroll = useRef(cached?.scroll ?? 0);
  const traceID = useMemo(() => anchor && identifiers(anchor, settings.traceKeys)[0], [anchor, settings.traceKeys]);
  const canSearch = revision > 0 && !error;
  const service = (row: Row) => row.labels[settings.serviceLabel];
  const matches = (row: Row) =>
    !!traceID && identifiers(row, settings.traceKeys).some((id) => id.value === traceID.value);

  useEffect(() => {
    const controller = new AbortController();
    active.current = controller;
    const signal = controller.signal;
    verifyDatasource(settings.datasourceUid, signal)
      .then(async () => {
        if (signal.aborted) {
          return;
        }
        verify(true);
        volume(settings, pivot, signal, [])
          .then(setNearby)
          .catch((err) => {
            if (!signal.aborted) {
              setVolumeError(reason(err));
            }
          });
        if (!cached) {
          await timeline.request(reader(settings, zone, signal), timeline.initial(), signal);
        }
        update((n) => n + 1);
      })
      .catch((err) => {
        if (!signal.aborted) {
          setError(reason(err));
        }
      })
      .finally(() => {
        if (!signal.aborted) {
          setLoading(false);
        }
      });
    return () => {
      controller.abort();
      active.current?.abort();
    };
  }, [settings, zone, pivot, timeline, retry, cached]);

  useEffect(() => {
    if (!traceID || !canSearch) {
      return;
    }
    const controller = new AbortController();
    relatedByID(reader(settings, zone, controller.signal), settings, traceID, pivot, wider ? 300000 : 10000).then(
      (value) => {
        if (!controller.signal.aborted) {
          setTrace(value);
        }
      }
    );
    return () => controller.abort();
  }, [traceID, settings, pivot, zone, wider, canSearch]);

  const displayed = JSON.stringify(timeline.services);
  useEffect(() => {
    if (!verified) {
      return;
    }
    const controller = new AbortController();
    volume(settings, pivot, controller.signal, JSON.parse(displayed))
      .then(setStrips)
      .catch((err) => {
        if (!controller.signal.aborted) {
          setVolumeError(reason(err));
        }
      });
    return () => controller.abort();
  }, [displayed, settings, pivot, verified]);

  function sync() {
    const params = locationService.getSearch();
    params.delete('service');
    timeline.services.forEach((s) => params.append('service', s));
    locationService.replace({ ...locationService.getLocation(), search: '?' + params.toString() });
    update((n) => n + 1);
  }
  async function request(tasks: Parameters<Timeline['request']>[1], recenter = false) {
    if (!canSearch || loading || !tasks.length) {
      return;
    }
    setLoading(true);
    setError('');
    const controller = new AbortController();
    active.current = controller;
    try {
      await timeline.request(reader(settings, zone, controller.signal), tasks, controller.signal);
      sync();
      if (recenter) {
        center((n) => n + 1);
      }
    } catch (err) {
      if (!controller.signal.aborted) {
        setError(reason(err));
      }
    } finally {
      if (!controller.signal.aborted) {
        setLoading(false);
      }
    }
  }
  function add(names: string[]) {
    const missing = names.filter((s) => s && !timeline.services.includes(s));
    showDrawer(undefined);
    void request(timeline.initial(missing), true);
    setName('');
  }
  useLayoutEffect(() => {
    if (!memory || !canSearch) {
      return;
    }
    return () => saveView(memory, { source, timeline, scroll: scroll.current, filter, hideInfo, onlyTrace, selected });
  }, [memory, canSearch, source, timeline, filter, hideInfo, onlyTrace, selected]);
  const { from, to, rows } = timeline.window();
  const { gaps } = timeline;
  const traceServices = new Set(
    [...(trace?.rows ?? []), ...rows.filter(matches)].map(service).filter((s) => s && !timeline.services.includes(s))
  );
  const suggestions = Array.from(nearby?.strips.values() ?? [])
    .filter((strip) => !timeline.services.includes(strip.name))
    .map((strip) => ({
      name: strip.name,
      errors: strip.errors.reduce((a, b) => a + b, 0),
      hits: trace?.rows.filter((r) => service(r) === strip.name).length ?? 0,
    }))
    .sort((a, b) => b.hits - a.hits || b.errors - a.errors);
  const visible = rows.filter(
    (r) =>
      r.line.includes(filter) && (!hideInfo || r.labels[settings.levelLabel] !== 'info') && (!onlyTrace || matches(r))
  );

  const items = itemsFor(visible);
  const cutoff = started - settings.uploadDelay * 60000;
  const anchorKey = anchor && identity(anchor);
  const focused = anchorKey ? visible.findIndex((r) => identity(r) === anchorKey) : -1;
  const nearest = visible.reduce(
    (best, row, i) => (best < 0 || Math.abs(row.ms - pivot) < Math.abs(visible[best].ms - pivot) ? i : best),
    -1
  );
  const start = focused >= 0 ? focused : nearest;
  const shown = timeline.services;
  const skipped = [filter && 'text', hideInfo && 'Hide info', onlyTrace && 'Only this trace']
    .filter(Boolean)
    .join(', ');
  const rail = (
    <div style={{ display: 'flex', flexDirection: 'column', gap: 8 }}>
      <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between' }}>
        <strong>Services · {shown.length}</strong>
        <Button variant="secondary" size="sm" icon="plus" onClick={() => showDrawer('add')}>
          Add
        </Button>
      </div>
      {traceServices.size > 0 && (
        <Button disabled={loading} size="sm" onClick={() => add([...traceServices])}>
          Add {traceServices.size} matching {traceServices.size === 1 ? 'service' : 'services'}
        </Button>
      )}
      <div style={{ fontSize: 12, color: theme.colors.text.secondary }}>Stored bytes · 30 min · Errors in red</div>
      {strips && (
        <div style={{ display: 'flex', justifyContent: 'space-between', fontSize: 12 }}>
          {[0, 900000, 1800000].map((n) => (
            <span key={n}>{format(strips.start + n, zone).slice(11, 16)}</span>
          ))}
        </div>
      )}
      {volumeError && <span role="status">Volume unavailable. {volumeError}</span>}
      {(nearby?.partial.some(Boolean) || strips?.partial.some(Boolean)) && (
        <span role="status">Volume limited. Some services may be missing.</span>
      )}
      {shown.map((s) => {
        const strip = strips?.strips.get(s);
        const max = Math.max(1, ...(strip?.bytes ?? []));
        const pct = (ms: number) => Math.max(0, Math.min(100, (100 * (ms - (strips?.start ?? 0))) / 1800000)) + '%';
        return (
          <div key={s}>
            <div style={{ display: 'flex', alignItems: 'center', justifyContent: 'space-between', gap: 4 }}>
              <span
                title={s}
                style={{ overflow: 'hidden', whiteSpace: 'nowrap', textOverflow: 'ellipsis', fontSize: 13 }}
              >
                {s}
              </span>
              <Button
                size="sm"
                variant="secondary"
                fill="text"
                icon="times"
                aria-label={'Remove ' + s}
                disabled={loading || shown.length === 1}
                onClick={() => {
                  timeline.remove(s);
                  sync();
                  center((n) => n + 1);
                }}
              />
            </div>
            {strip && strips ? (
              <div
                style={{
                  position: 'relative',
                  display: 'flex',
                  height: 20,
                  alignItems: 'end',
                  background: theme.colors.background.secondary,
                }}
              >
                {strip.bytes.map((value, i) => {
                  const t = strips.start + i * 30000,
                    fraction = (100 * strip.errors[i]) / (value || 1);
                  const caption =
                    format(t, zone) +
                    ' · ' +
                    value +
                    ' bytes · ' +
                    strip.errors[i] +
                    ' error bytes' +
                    (strips.partial[i] ? ' · partial' : '') +
                    (t + 30000 > cutoff ? ' · uploads pending' : '');
                  return (
                    <button
                      key={i}
                      tabIndex={i === 30 ? 0 : -1}
                      onKeyDown={(e) => {
                        if (e.key === 'ArrowLeft' || e.key === 'ArrowRight') {
                          e.preventDefault();
                          const target =
                            e.key === 'ArrowRight'
                              ? e.currentTarget.nextElementSibling
                              : e.currentTarget.previousElementSibling;
                          if (target instanceof HTMLButtonElement) {
                            target.focus();
                          }
                        }
                      }}
                      title={caption}
                      aria-label={s + ' ' + caption}
                      onClick={() => investigate(s, t + 15000, zone, undefined, shown)}
                      style={{
                        flex: 1,
                        cursor: 'pointer',
                        height: Math.max(3, (20 * value) / max),
                        minWidth: 0,
                        border: 0,
                        padding: 0,
                        marginRight: 1,
                        background: !value
                          ? theme.colors.border.medium
                          : 'linear-gradient(to top,' +
                            theme.colors.error.text +
                            ' ' +
                            fraction +
                            '%, ' +
                            theme.colors.text.secondary +
                            ' ' +
                            fraction +
                            '%)',
                      }}
                    />
                  );
                })}
                <div
                  style={{
                    position: 'absolute',
                    pointerEvents: 'none',
                    inset: '0 0 0 ' + pct(cutoff),
                    background:
                      'repeating-linear-gradient(135deg,transparent 0 3px,' + theme.colors.border.strong + ' 3px 4px)',
                  }}
                />
                <div
                  style={{
                    position: 'absolute',
                    pointerEvents: 'none',
                    top: 0,
                    bottom: 0,
                    left: pct(from),
                    right: 'calc(100% - ' + pct(to) + ')',
                    background: theme.colors.action.selected,
                    outline: '1px solid ' + theme.colors.primary.text,
                  }}
                />
                <div
                  style={{
                    position: 'absolute',
                    pointerEvents: 'none',
                    top: -2,
                    bottom: -2,
                    left: pct(pivot),
                    borderLeft: '2px solid ' + theme.colors.primary.text,
                  }}
                />
              </div>
            ) : (
              <span style={{ fontSize: 12 }}>
                {volumeError || error ? 'Strip unavailable' : strips ? 'No stored volume' : 'Loading strip…'}
              </span>
            )}
          </div>
        );
      })}
      {traceID && !wider && (
        <Button variant="secondary" size="sm" onClick={() => widen(true)}>
          Search trace ±5 min
        </Button>
      )}
    </div>
  );

  return (
    <>
      <div className="apm-flex" style={{ paddingBlock: 8 }}>
        <div style={{ flex: '1 1 340px', minWidth: 0 }}>
          <h1
            className="apm-title"
            style={{ whiteSpace: 'nowrap', overflow: 'hidden', textOverflow: 'ellipsis' }}
            title={anchor?.line}
          >
            {anchor ? <Message line={anchor.line} raw={mode.raw} /> : shown[0] + ' timeline'}
          </h1>
          <div className="apm-note" style={{ overflowWrap: 'anywhere' }}>
            {anchor && (
              <>
                {service(anchor)} · <strong>{anchor.labels[settings.levelLabel]}</strong> ·{' '}
              </>
            )}
            Start · {format(pivot, zone)}.{String(pivot % 1000).padStart(3, '0')} {displayZone(zone)}
            {focused < 0 && nearest >= 0 && ' · Nearest visible event marked'}
          </div>
        </div>
        <Button variant="secondary" size="sm" disabled={start < 0} onClick={() => center((n) => n + 1)}>
          Jump to start
        </Button>
        <Button
          size="sm"
          title={shown.join(', ') + ' · ' + bounds(absolute(from, to), zone)}
          onClick={() => openLogs(absolute(from, to), zone, { services: shown })}
        >
          Open in Logs
        </Button>
        <Dropdown
          overlay={
            <Menu>
              <RawLines {...mode} />
              <Menu.Item
                label="New investigation"
                onClick={() => locationService.push(base + '/investigate?' + new URLSearchParams({ timezone: zone }))}
              />
            </Menu>
          }
        >
          <Button variant="secondary" fill="text" size="sm" icon="angle-down">
            More
          </Button>
        </Dropdown>
      </div>
      {error && (
        <Alert title={error} severity="error">
          <Button
            onClick={() => {
              setError('');
              setLoading(true);
              restart((n) => n + 1);
            }}
          >
            Retry
          </Button>
        </Alert>
      )}
      <div
        ref={ref}
        className="apm-fill"
        style={{ display: 'flex', gap: 16, borderTop: '1px solid var(--apm-line)', minHeight: 350 }}
      >
        {!phone && (
          <aside
            aria-label="Timeline services"
            style={{ width: 224, overflowY: 'auto', padding: '8px 12px 0 0', borderRight: '1px solid var(--apm-line)' }}
          >
            {rail}
          </aside>
        )}
        <div style={{ display: 'flex', flex: 1, minWidth: 0, flexDirection: 'column' }}>
          <div className="apm-flex" style={{ paddingBlock: 8 }}>
            {phone && (
              <Button size="sm" variant="secondary" onClick={() => showDrawer('services')}>
                Services · {shown.length}
              </Button>
            )}
            <div style={{ flex: '1 1 150px', maxWidth: 280 }}>
              <Input
                aria-label="Filter loaded lines"
                placeholder="Filter loaded lines"
                value={filter}
                onChange={(e) => filterBy(e.currentTarget.value)}
              />
            </div>
            <Checkbox label="Hide info" value={hideInfo} onChange={(e) => hide(e.currentTarget.checked)} />
            {traceID && (
              <Checkbox label="Only this trace" value={onlyTrace} onChange={(e) => restrict(e.currentTarget.checked)} />
            )}
            <span className="apm-note apm-push" aria-live="polite">
              {visible.length} shown · {rows.length} loaded · {(to - from) / 1000} s
            </span>
          </div>
          <div className="apm-flex apm-note" style={{ paddingBottom: 6 }}>
            <span>{bounds(absolute(from, to), zone)}</span>
            {cutoff < to && <span>Logs after {format(cutoff, zone).slice(11)} may still arrive.</span>}
            <span>Nearby events may be unrelated.</span>
          </div>
          {skipped && <div className="apm-note">Open in Logs keeps the services and range. It omits {skipped}.</div>}
          {timeline.trimmed && <div role="status">Kept at most 5,000 lines. The far edge was dropped.</div>}
          {(!!gaps.length || !!trace?.warnings.length) && (
            <div style={{ maxHeight: 110, overflow: 'auto', fontSize: 13 }} role="status">
              {trace?.warnings.map((message) => (
                <div key={message} className={message.includes(unconfirmed) ? 'apm-note' : ''}>
                  {message}
                </div>
              ))}
              {gaps.map((gap, i) => (
                <div
                  key={i}
                  className={gap.message === unconfirmed ? 'apm-note' : ''}
                  style={{ overflowWrap: 'anywhere' }}
                >
                  <strong>{gap.service}</strong> · {bounds(absolute(gap.from, gap.to), zone)} · {gap.message}{' '}
                  {!gap.blocked && (
                    <button className="apm-link" disabled={loading} onClick={() => request([gap])}>
                      Retry {gap.service}
                    </button>
                  )}
                </div>
              ))}
            </div>
          )}
          {loading ? (
            <div className="apm-flex" style={{ minHeight: 32 }}>
              <LoadingPlaceholder text="Loading lines…" />
              <Button
                size="sm"
                variant="secondary"
                onClick={() => {
                  active.current?.abort();
                  if (!revision) {
                    setError('Initial load cancelled.');
                  }
                  setLoading(false);
                }}
              >
                Cancel
              </Button>
            </div>
          ) : (
            <button
              className="apm-link"
              style={{ height: 32 }}
              disabled={!canSearch}
              onClick={() => request(timeline.extend('backward'))}
            >
              Load earlier
            </button>
          )}
          {!visible.length && !loading && !error && !gaps.length && (
            <EmptyState hideImage variant="not-found" message="No loaded lines match. Clear the filter or load more." />
          )}
          <EventList
            items={items}
            title="Timeline"
            settings={settings}
            raw={mode.raw}
            zone={zone}
            phone={width > 0 && width < 650}
            initialTop={cached?.scroll}
            selected={selected && items.find((item) => item.row === selected)}
            onSelect={(item) => select(item.row)}
            onScroll={(value) => {
              scroll.current = value;
            }}
            timeline={{ pivot, start, matches, jump }}
          />
          <button
            className="apm-link"
            style={{ height: 32 }}
            disabled={loading || !canSearch}
            onClick={() => request(timeline.extend('forward'))}
          >
            Load later
          </button>
        </div>
      </div>
      {drawer && (
        <Drawer
          title={drawer === 'services' ? 'Timeline services' : 'Add service'}
          size="sm"
          onClose={() => showDrawer(undefined)}
        >
          {drawer === 'services' ? (
            rail
          ) : (
            <div style={{ display: 'grid', gap: 12, justifyItems: 'start' }}>
              <LabelPicker
                label="Add service"
                settings={settings}
                range={absolute(from, to)}
                exclude={shown}
                value={name}
                onChange={setName}
              />
              <Button disabled={loading || !name || shown.includes(name)} onClick={() => add([name])}>
                Add service
              </Button>
              {!!suggestions.length && <strong>Nearby services</strong>}
              {suggestions.slice(0, 8).map((s) => (
                <Button key={s.name} variant="secondary" icon="plus" disabled={loading} onClick={() => add([s.name])}>
                  {s.name}
                  {s.hits ? ' · ' + s.hits + (s.hits === 1 ? ' trace hit' : ' trace hits') : ''}
                </Button>
              ))}
            </div>
          )}
        </Drawer>
      )}
      {selected && (
        <LogDrawer
          row={selected}
          raw={mode.raw}
          onClose={() => select(undefined)}
          expr=""
          settings={settings}
          zone={zone}
        />
      )}
    </>
  );
}
