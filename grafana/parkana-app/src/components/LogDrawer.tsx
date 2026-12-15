import React, { useEffect, useState, useMemo, useRef, useLayoutEffect } from 'react';
import { PanelData } from '@grafana/data';
import { locationService } from '@grafana/runtime';
import { Alert, Button, Drawer, Dropdown, Menu, EmptyState, LoadingPlaceholder, Tab, TabsBar, Text } from '@grafana/ui';
import { reason, unconfirmed } from '../client';
import { format } from '../navigation';
import { Settings, list } from '../queries';
import { context, Related, relatedByID, similar } from '../related';
import { absolute, contextProblem, fields, identifiers, identity, reader, Row, rows } from '../rows';
import { investigate, startRegex } from '../search';
import { detailLine, preference, remember } from '../message';
import { DrawerBody } from './Shell';
import { EventList, FieldReader, Item, itemsFor, Message, ReaderMenu, useRawLines, useWidth } from './EventList';

interface Common {
  settings: Settings;
  zone: string;
  expr: string;
}
type Filter = (key: string, value: string, exclude: boolean) => void;
type Zoom = (range: { from: number; to: number }) => void;

// Only one history entry retains an open reader. Keep contents out of URLs.
let saved: { history: string; selected?: Item; top: number } | undefined;

export function LogResults({
  data,
  settings,
  zone,
  expr,
  title,
  height,
  onZoom,
  onFilter,
  pick,
  fields: reader,
  single,
  raw,
}: Common & {
  data: PanelData;
  title: string;
  height?: number;
  onZoom: Zoom;
  pick?: (line: Row) => void;
  fields?: FieldReader;
  onFilter?: Filter;
  single?: boolean;
  raw?: boolean;
}) {
  const { ref, width } = useWidth<HTMLDivElement>();
  const own = useRawLines();
  const rawLines = raw ?? own.raw;
  const items = useMemo(() => itemsFor(rows(data).reverse()), [data]);
  const location = locationService.getLocation?.();
  // A direct Grafana entry has no history key until the first push.
  const history = location?.key ?? (location && 'initial:' + location.pathname + location.search);
  const [restore] = useState(() => (history && saved?.history === history ? saved : undefined));
  const [selected, select] = useState<Item | undefined>(restore?.selected);
  const position = useRef(restore?.top ?? 0);
  const [size, resize] = useState(() => Math.max(320, Math.min(640, Number(preference('width', '400')) || 400)));
  const phone = !!width && width < 630;
  const overlay = !!width && width < 850;
  const service = title === 'Latest errors';
  const drag = useRef<{ x: number; width: number } | undefined>(undefined);
  const paneWidth = Math.min(size, Math.max(320, width - 426));
  const close = () => {
    select(undefined);
    ref.current
      ?.querySelector<HTMLElement>('[data-current=true], [role=listitem][tabindex="0"]')
      ?.focus({ preventScroll: true });
  };
  const setWidth = (n: number) => {
    const value = Math.max(320, Math.min(n, 640));
    resize(value);
    remember('width', String(value));
  };
  useLayoutEffect(() => {
    return () => {
      if (history) {
        saved = { history, selected, top: position.current };
      }
    };
  }, [history, selected]);
  useLayoutEffect(() => {
    if (selected && (overlay || restore)) {
      ref.current?.querySelector<HTMLElement>('[aria-label="Close details"]')?.focus({ preventScroll: true });
    }
  }, [overlay, selected, restore, ref]);
  const mark = selected && items.some((item) => item.key === selected.key);
  return (
    <>
      {raw === undefined && (
        <div className="apm-flex" style={{ paddingBlock: 6, gap: 4 }}>
          <h3 className="apm-title">{title}</h3>
          {service && items.length >= 5 && <span className="apm-note">Newest 5 · Older lines possible</span>}
          <span className="apm-push" />
          <ReaderMenu {...own} />
        </div>
      )}
      <div
        ref={ref}
        className={service || height ? '' : 'apm-fill'}
        style={{
          display: !items.length && !selected ? 'none' : 'flex',
          position: 'relative',
          gap: 16,
          height:
            height ??
            (service ? (selected && !overlay ? 470 : (phone ? 56 : 28) * items.length + (phone ? 0 : 32)) : undefined),
        }}
        onKeyDown={(e) => {
          if (selected && e.key === 'Escape') {
            e.stopPropagation();
            close();
          }
        }}
      >
        <EventList
          fields={reader}
          items={items}
          settings={settings}
          selected={selected}
          zone={zone}
          single={single}
          title={title}
          phone={phone}
          raw={rawLines}
          initialTop={restore?.top}
          onScroll={(n) => {
            position.current = n;
          }}
          onSelect={select}
        />
        {selected && (
          <aside
            role="region"
            aria-label="Event details"
            style={{
              ...(overlay
                ? { position: 'fixed', inset: 0, zIndex: 1000, padding: 12 }
                : { position: 'relative', width: paneWidth, paddingLeft: 16 }),
              background: 'var(--apm-bg)',
              minHeight: 0,
              display: 'flex',
              flexDirection: 'column',
            }}
          >
            {!overlay && (
              <div
                tabIndex={0}
                role="separator"
                aria-orientation="vertical"
                aria-label="Resize details"
                aria-valuenow={paneWidth}
                aria-valuemin={320}
                aria-valuemax={Math.min(640, width - 426)}
                style={{
                  position: 'absolute',
                  top: 0,
                  bottom: 0,
                  left: -6,
                  width: 12,
                  display: 'grid',
                  placeItems: 'center',
                  cursor: 'col-resize',
                  touchAction: 'none',
                  background: 'linear-gradient(90deg, transparent 5px,var(--apm-line) 5px 6px,transparent 6px)',
                }}
                onPointerDown={(e) => {
                  e.currentTarget.setPointerCapture(e.pointerId);
                  drag.current = { x: e.clientX, width: paneWidth };
                }}
                onPointerMove={(e) => {
                  if (drag.current) {
                    resize(
                      Math.round(
                        Math.max(320, Math.min(width - 426, 640, drag.current.width + drag.current.x - e.clientX))
                      )
                    );
                  }
                }}
                onLostPointerCapture={() => {
                  drag.current = undefined;
                  setWidth(paneWidth);
                }}
                onKeyDown={(e) => {
                  const n = { Home: 320, End: 640, ArrowLeft: paneWidth + 16, ArrowRight: paneWidth - 16 }[e.key];
                  if (n !== undefined) {
                    e.preventDefault();
                    setWidth(Math.min(n, width - 426));
                  }
                }}
              >
                <span style={{ background: 'var(--apm-edge)', width: 4, height: 36, borderRadius: 4 }} />
              </div>
            )}
            {!mark && <span className="apm-note">This event is outside the refreshed list.</span>}
            <EventDetails
              key={selected.key}
              row={selected.row}
              settings={settings}
              zone={zone}
              expr={expr}
              raw={rawLines}
              onFilter={onFilter}
              onZoom={onZoom}
              pick={pick}
              onClose={close}
            />
          </aside>
        )}
      </div>
    </>
  );
}
export function AppTabs({ children }: { children: React.ReactNode }) {
  return (
    <div
      onKeyDown={(e) => {
        if (e.key !== 'ArrowLeft' && e.key !== 'ArrowRight') {
          return;
        }
        const tabs = Array.from(
          e.currentTarget.querySelectorAll<HTMLButtonElement>('[role="tab"]:not(:disabled):not([aria-disabled="true"])')
        );
        const current = tabs.indexOf(e.target as HTMLButtonElement);
        if (current < 0) {
          return;
        }
        e.preventDefault();
        tabs[(current + tabs.length + (e.key === 'ArrowLeft' ? -1 : 1)) % tabs.length].focus();
      }}
    >
      <TabsBar>{children}</TabsBar>
    </div>
  );
}

interface DetailProps extends Common {
  row: Row;
  onClose: () => void;
  raw?: boolean;
  onFilter?: Filter;
  onZoom?: Zoom;
  pick?: (line: Row) => void;
}

export function LogDrawer(props: DetailProps) {
  return (
    <Drawer title="Related logs" onClose={props.onClose} size="md">
      <DrawerBody>
        <EventDetails {...props} />
      </DrawerBody>
    </Drawer>
  );
}

function EventDetails({ settings, zone, expr, row, onClose, raw = false, onFilter, onZoom, pick }: DetailProps) {
  const service = row.labels[settings.serviceLabel];
  const tabs = [
    { label: 'Trace', why: identifiers(row, settings.traceKeys).length ? '' : 'No trace ID on this line.' },
    { label: 'Request', why: identifiers(row, settings.requestKeys).length ? '' : 'No request ID on this line.' },
    { label: 'Context', why: contextProblem(row, expr) },
    { label: 'Similar', why: '' },
  ];
  const [tab, setTab] = useState(() => tabs.findIndex((t) => !t.why));
  const [copied, copy] = useState('');
  async function put(text: string, what: string) {
    try {
      await navigator.clipboard.writeText(text);
      copy(what + ' copied');
    } catch {
      copy('Could not copy. Select and copy the text.');
    }
  }
  const [selection, setSelection] = useState('');
  const displayed = useMemo(() => detailLine(row.line), [row.line]);
  const groups = [
    ['Label', row.labels],
    ['Metadata', row.metadata],
    ['Parsed', row.parsed],
    ['Line', fields(row.line)],
  ] as const;
  const start = () => investigate(service, row.ms, zone, row);
  return (
    <>
      <div className="apm-flex" style={{ minHeight: 36 }}>
        <h3 className="apm-title" style={{ flex: 1 }}>
          {service}{' '}
          <span
            style={{
              color: list(settings.errorValues).includes(row.labels[settings.levelLabel])
                ? 'var(--apm-hot)'
                : 'var(--apm-muted)',
            }}
          >
            {row.labels[settings.levelLabel]}
          </span>
        </h3>
        <Button variant="secondary" fill="text" aria-label="Close details" icon="times" onClick={onClose}>
          Close
        </Button>
      </div>
      <div
        style={{
          overflow: 'auto',
          overflowWrap: 'anywhere',
          scrollbarWidth: 'thin',
          fontSize: 13,
          display: 'grid',
          gridTemplateColumns: 'minmax(0,1fr)',
          alignContent: 'start',
          gridAutoRows: 'max-content',
          gap: 10,
          paddingRight: 4,
        }}
      >
        <span style={{ font: '12px/18px var(--apm-mono)' }}>
          {format(row.ms, zone)}.{row.ns.slice(-9).padStart(9, '0')}{' '}
          {zone === 'browser'
            ? Intl.DateTimeFormat().resolvedOptions().timeZone
            : zone.toUpperCase() === 'UTC'
              ? 'UTC'
              : zone}
        </span>
        <pre
          onMouseUp={(e) => {
            const selected = window.getSelection();
            setSelection(
              selected &&
                e.currentTarget.contains(selected.anchorNode) &&
                e.currentTarget.contains(selected.focusNode) &&
                row.line.includes(selected.toString())
                ? selected.toString()
                : ''
            );
          }}
          style={{
            background: 'var(--apm-sub)',
            color: 'inherit',
            whiteSpace: 'pre-wrap',
            overflowWrap: 'normal',
            wordBreak: 'normal',
            padding: 10,
            margin: 0,
            maxHeight: 160,
            overflow: 'auto',
            font: '13px/20px var(--apm-mono)',
          }}
        >
          {displayed}
        </pre>
        <div className="apm-flex">
          <button className="apm-link" onClick={() => put(row.line, 'Line')}>
            Copy line
          </button>
          <Button
            variant="secondary"
            size="sm"
            fill="text"
            onClick={() =>
              pick ? pick(row) : startRegex(absolute(row.ms - 1800000, row.ms + 1800000), zone, row, service)
            }
          >
            {pick ? 'Add to samples' : 'Build a regex'}
          </Button>
          <Dropdown
            overlay={
              <Menu>
                <Menu.Item label="This service only" onClick={start} />
                <Menu.Item label="Copy JSON" onClick={() => put(JSON.stringify(row), 'JSON')} />
                {onZoom && (
                  <Menu.Item
                    label="Zoom to this minute"
                    onClick={() => onZoom({ from: row.ms - 30000, to: row.ms + 30000 })}
                  />
                )}
                {onFilter && (
                  <>
                    <Menu.Item
                      label={selection ? 'Include selected text' : 'Include line text'}
                      onClick={() => onFilter('', selection || row.line, false)}
                    />
                    <Menu.Item
                      label={selection ? 'Exclude selected text' : 'Exclude line text'}
                      onClick={() => onFilter('', selection || row.line, true)}
                    />
                  </>
                )}
              </Menu>
            }
          >
            <Button variant="secondary" fill="text" aria-label="Event actions" icon="ellipsis-h" size="sm" />
          </Dropdown>
        </div>
        {copied && <span role="status">{copied}</span>}
        <AppTabs>
          {tabs.map((t, i) => (
            <Tab
              key={t.label}
              label={t.label}
              active={tab === i}
              disabled={!!t.why}
              title={t.why}
              onChangeTab={() => setTab(i)}
            />
          ))}
        </AppTabs>
        {tabs.some((t) => t.why) && (
          <details className="apm-note">
            <summary>Unavailable searches</summary>
            {tabs.map(
              (t) =>
                t.why && (
                  <div key={t.label}>
                    {t.label} · {t.why}
                  </div>
                )
            )}
          </details>
        )}
        <Matches key={tab} tab={tab} row={row} zone={zone} settings={settings} raw={raw} />
        <h4 className="apm-title">Fields</h4>
        {groups.map(([source, values]) =>
          Object.entries(values).map(([key, value]) => {
            const canFilter =
              onFilter &&
              source !== 'Line' &&
              (source !== 'Parsed' || /\|\s*(json|logfmt|regexp|pattern)\b/.test(expr)) &&
              /^[a-zA-Z_][a-zA-Z_0-9]*$/.test(key);
            return (
              <div
                key={source + key}
                style={{
                  display: 'grid',
                  gridTemplateColumns: 'minmax(80px,28%) minmax(0,1fr) auto',
                  alignItems: 'start',
                  gap: 8,
                  font: '13px/20px var(--apm-mono)',
                }}
              >
                <span style={{ color: 'var(--apm-muted)' }}>{key}</span>
                <Dropdown
                  overlay={
                    <Menu>
                      {canFilter && <Menu.Item label="Include" onClick={() => onFilter(key, value, false)} />}
                      {canFilter && <Menu.Item label="Exclude" onClick={() => onFilter(key, value, true)} />}
                      <Menu.Item label="Copy value" onClick={() => put(value, 'Value')} />
                    </Menu>
                  }
                >
                  <button
                    className="apm-link"
                    style={{ font: 'inherit', textAlign: 'left', overflowWrap: 'anywhere', whiteSpace: 'pre-wrap' }}
                  >
                    {value || '""'}
                  </button>
                </Dropdown>
                <small className="apm-note">{source}</small>
              </div>
            );
          })
        )}
        <span className="apm-note">Timestamp · {row.ns} ns</span>
      </div>
    </>
  );
}
function Matches({
  tab,
  row,
  zone,
  settings,
  raw,
}: {
  raw: boolean;
  tab: number;
  row: Row;
  zone: string;
  settings: Settings;
}) {
  const [result, set] = useState<Related>();
  const id = tab < 2 ? identifiers(row, tab === 0 ? settings.traceKeys : settings.requestKeys)[0] : undefined;
  useEffect(() => {
    const controller = new AbortController();
    const read = reader(settings, zone, controller.signal);
    const lookup = identifiers(row, tab === 0 ? settings.traceKeys : settings.requestKeys)[0];
    const work =
      tab < 2
        ? relatedByID(read, settings, lookup, row.ms)
        : tab === 2
          ? context(read, row)
          : similar(read, row, settings);
    work
      .then((found) => {
        if (!controller.signal.aborted) {
          set(found);
        }
      })
      .catch((error) => {
        if (!controller.signal.aborted) {
          set({ rows: [], warnings: [reason(error)], expressions: [] });
        }
      });
    return () => controller.abort();
  }, [tab, row, zone, settings]);
  if (!result) {
    return <LoadingPlaceholder text="Finding related lines…" />;
  }

  const service = row.labels[settings.serviceLabel];
  const services = [...new Set([service, ...result.rows.map((r) => r.labels[settings.serviceLabel])].filter(Boolean))];
  return (
    <>
      {id ? (
        <div>
          <h4 className="apm-title">
            {result.rows.length} lines share this {tab === 0 ? 'trace' : 'request'}
          </h4>
          <div className="apm-note">
            {services.length} services · {id.key} from {id.source} · ±5 min
          </div>
        </div>
      ) : (
        <Text>
          {tab === 2
            ? 'Same indexed labels, five minutes either side.'
            : 'Contains the same text, 30 minutes either side.'}
        </Text>
      )}
      {result.warnings.map((w) =>
        w.includes(unconfirmed) ? (
          <span key={w} className="apm-note">
            {w}
          </span>
        ) : (
          <Alert key={w} severity="warning" title={w} />
        )
      )}
      {result.rows.length === 0 && !result.warnings.length && (
        <EmptyState hideImage variant="not-found" message="No matching lines." />
      )}
      <div style={{ maxHeight: 180, overflow: 'auto', scrollbarWidth: 'thin' }}>
        {result.rows.map((line, i) => {
          const current = identity(line) === identity(row);
          const name = line.labels[settings.serviceLabel];
          const delta = (line.ms - row.ms) / 1000;
          return (
            <div
              key={i}
              style={{
                display: 'grid',
                alignItems: 'center',
                gridTemplateColumns: '64px minmax(68px,25%) minmax(0,1fr)',
                gap: 6,
                lineHeight: '24px',
              }}
            >
              <span className="apm-note" title={format(line.ms, zone)}>
                {current ? 'Start' : (delta > 0 ? '+' : '') + delta.toFixed(3) + ' s'}
              </span>
              <button
                className="apm-link"
                style={{
                  overflow: 'hidden',
                  textOverflow: 'ellipsis',
                  whiteSpace: 'nowrap',
                  textAlign: 'left',
                  fontWeight: current ? 600 : 400,
                }}
                title={name}
                onClick={() => investigate(name, line.ms, zone, line)}
              >
                {name}
              </button>
              <span
                style={{
                  font: '12px/20px var(--apm-mono)',
                  whiteSpace: 'pre',
                  overflow: 'hidden',
                  textOverflow: 'ellipsis',
                }}
                title={line.line}
              >
                <Message line={line.line} raw={raw} />
              </span>
            </div>
          );
        })}
      </div>
      <div className="apm-flex">
        <Button onClick={() => investigate(service, row.ms, zone, row, id ? services : [])}>
          Open timeline{id ? ' · ' + services.length + ' service' + (services.length === 1 ? '' : 's') : ''}
        </Button>
        <details className="apm-note">
          <summary>Show LogQL</summary>
          {result.expressions.map((q) => (
            <pre key={q} style={{ whiteSpace: 'pre-wrap' }}>
              {q}
            </pre>
          ))}
        </details>
      </div>
    </>
  );
}
