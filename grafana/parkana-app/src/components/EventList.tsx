import React, { useLayoutEffect, useMemo, useRef, useState } from 'react';
import { css } from '@emotion/css';

import { Button, Dropdown, Menu } from '@grafana/ui';
import { identity, Row } from '../rows';
import { list, Settings } from '../queries';
import { messageParts, preference, remember } from '../message';

export function useRawLines() {
  const [raw, set] = useState(() => preference('raw', 'false') === 'true');
  const toggle = () => {
    remember('raw', String(!raw));
    set(!raw);
  };
  return { raw, toggle };
}
export function RawLines({ raw, toggle }: ReturnType<typeof useRawLines>) {
  return <Menu.Item label="Raw lines" icon={raw ? 'check' : 'square-shape'} onClick={toggle} />;
}
export function ReaderMenu(props: ReturnType<typeof useRawLines>) {
  return (
    <Dropdown
      overlay={
        <Menu>
          <RawLines {...props} />
        </Menu>
      }
    >
      <Button variant="secondary" fill="text" icon="angle-down">
        More
      </Button>
    </Dropdown>
  );
}
export function Message({ line, raw }: { line: string; raw: boolean }) {
  const parts = useMemo(() => (raw ? undefined : messageParts(line)), [raw, line]);
  return parts ? (
    <>
      {parts.message}
      {parts.extra && <span style={{ color: 'var(--apm-muted)' }}> {parts.extra}</span>}
    </>
  ) : (
    <>{line}</>
  );
}

export function useWidth<T extends HTMLElement>() {
  const ref = useRef<T>(null);
  const [size, set] = useState({ width: 0, height: 0 });
  useLayoutEffect(() => {
    const node = ref.current;
    if (!node || typeof ResizeObserver === 'undefined') {
      return;
    }
    const observer = new ResizeObserver(() => set({ width: node.clientWidth, height: node.clientHeight }));
    observer.observe(node);
    set({ width: node.clientWidth, height: node.clientHeight });
    return () => observer.disconnect();
  }, []);
  return { ref, ...size };
}

const layout = css({
  display: 'flex',
  flexDirection: 'column',
  flex: 1,
  minWidth: 0,
  minHeight: 0,
  '& .apm-grid': {
    display: 'grid',
    alignItems: 'center',
    gridTemplateColumns: '100px 52px minmax(112px,19%) minmax(0,1fr)',
    gap: '0 8px',
    paddingInline: 8,
  },
  '&[data-single=true] .apm-grid': { gridTemplateColumns: '100px 52px minmax(0,1fr)' },
  '& .apm-head': { height: 32, background: 'var(--apm-sub)', borderBottom: '1px solid var(--apm-line)', flexShrink: 0 },
  '& .apm-event': {
    font: '13px/20px var(--apm-mono)',
    cursor: 'pointer',
    userSelect: 'text',
    position: 'absolute',
    width: '100%',
  },
  '& .apm-event > span': { overflow: 'hidden', whiteSpace: 'nowrap', textOverflow: 'ellipsis' },
  '& .apm-event:hover': { background: 'var(--apm-hover)' },
  '& .apm-event[data-current=true]': { background: 'var(--apm-selected)', boxShadow: 'inset 3px 0 var(--apm-action)' },
  '&[data-phone=true] .apm-event': { gridTemplateColumns: '100px 52px minmax(0,1fr)', fontSize: 12, paddingBlock: 4 },
  '&[data-phone=true] .apm-event > span:last-child': { gridColumn: '1/-1' },
  '&[data-timeline=true] .apm-grid': { gridTemplateColumns: '100px 92px 52px minmax(104px,17%) minmax(0,1fr)' },
  '&[data-timeline=true][data-phone=true] .apm-event': {
    gridTemplateColumns: '91px 84px 44px minmax(0,1fr)',
    gap: '0 4px',
    paddingInline: 4,
  },
  '& [data-start=true]': { background: 'var(--apm-sub)', boxShadow: 'inset 3px 0 var(--apm-action)' },
  '&[data-fields=true] .apm-grid': {
    gridTemplateColumns: '100px 52px minmax(104px,15%) minmax(0,1fr) var(--field-width) 24px',
  },
  '&[data-fields=true][data-single=true] .apm-grid': {
    gridTemplateColumns: '100px 52px minmax(0,1fr) var(--field-width) 24px',
  },
  '&[data-fields=true][data-phone=true] .apm-event': {
    gridTemplateColumns: '92px 43px 1fr var(--field-width) 22px',
    gap: '0 4px',
    paddingInline: 4,
  },
  '&[data-fields=true][data-phone=true] .apm-event .field-line': { gridColumn: '1/-1', gridRow: 2 },
  '&[data-fields=true][data-phone=true] .apm-event .field-value': { gridColumn: 4, gridRow: 1 },
  '&[data-fields=true][data-phone=true] .apm-event > button:last-child': { gridColumn: 5, gridRow: 1 },
  '& .field-value': {
    textAlign: 'right',
    color: 'var(--apm-action)',
    overflow: 'hidden',
    whiteSpace: 'nowrap',
    textOverflow: 'ellipsis',
  },
  '& .field-line [data-value=true]': {
    color: 'var(--apm-action)',
    borderBottom: '1px dotted var(--apm-edge)',
    cursor: 'pointer',
  },
  '& .field-line [role=button]:hover, & .field-line [aria-pressed=true]': {
    background: 'var(--apm-selected)',
    color: 'var(--apm-action)',
    borderBottom: '1px solid var(--apm-action)',
  },
});
export interface FieldReader {
  name?: string;
  render: (row: Row, index: number) => React.ReactNode;
  value: (index: number) => React.ReactNode;
  add: (row: Row) => void;
}
export interface Item {
  key: string;
  row: Row;
}
export function itemsFor(rows: Row[]): Item[] {
  const seen = new Map<string, number>();
  return rows.map((row) => {
    const key = identity(row);
    const order = seen.get(key) ?? 0;
    seen.set(key, order + 1);
    return { key: key + ':' + order, row };
  });
}
interface Props {
  fields?: FieldReader;
  items: Item[];
  selected?: Item;
  onSelect: (item: Item) => void;
  settings: Settings;
  zone: string;
  single?: boolean;
  raw: boolean;
  phone: boolean;
  title: string;
  initialTop?: number;
  onScroll?: (value: number) => void;
  timeline?: { pivot: number; start: number; matches: (row: Row) => boolean; jump: number };
}

// Keep the visible window, a small overscan and the keyboard target mounted.
// While selecting text keep all intervening rows so native copy includes them.
export function EventList({
  items,
  selected,
  onSelect,
  settings,
  zone,
  single,
  raw,
  phone,
  title,
  initialTop = 0,
  onScroll,
  timeline,
  fields,
}: Props) {
  const { ref, height } = useWidth<HTMLDivElement>();
  const [scroll, setScroll] = useState(initialTop);
  const [focus, move] = useState(selected?.key ?? items[timeline?.start ?? 0]?.key ?? items[0]?.key);
  const [anchor, anchorAt] = useState<number>();
  const h = phone ? 56 : 28;
  const page = Math.max(1, Math.floor(height / h));
  const previous = useRef<{ items: Item[]; h: number } | undefined>(undefined);
  const focused = useMemo(
    () =>
      Math.max(
        0,
        items.findIndex((x) => x.key === focus)
      ),
    [items, focus]
  );
  const clock = useMemo(
    () =>
      new Intl.DateTimeFormat('en-GB', {
        timeZone: zone === 'browser' ? undefined : zone,
        hour: '2-digit',
        minute: '2-digit',
        second: '2-digit',
        fractionalSecondDigits: 3,
        hourCycle: 'h23',
      }),
    [zone]
  );
  const date = useMemo(
    () =>
      new Intl.DateTimeFormat('en-GB', {
        timeZone: zone === 'browser' ? undefined : zone,
        month: 'short',
        day: 'numeric',
      }),
    [zone]
  );
  const visible = Math.floor(scroll / h);
  const start = Math.max(0, Math.min(visible - 6, anchor ?? Infinity));
  const end = Math.min(items.length, Math.max(visible + page + 8, (anchor ?? 0) + 1));
  const errors = list(settings.errorValues);
  const indices = Array.from({ length: Math.max(0, end - start) }, (_, i) => start + i);
  if (focused < start) {
    indices.unshift(focused);
  } else if (focused >= end && items.length) {
    indices.push(focused);
  }
  useLayoutEffect(() => {
    const el = ref.current;
    if (!el) {
      return;
    }
    const old = previous.current;
    if (!old) {
      el.scrollTop = initialTop;
    } else if (old.items !== items || old.h !== h) {
      const index = Math.floor(scroll / old.h);
      const next = items.findIndex((x) => x.key === old.items[index]?.key);
      if ((scroll > 0 || timeline) && next >= 0) {
        el.scrollTop = next * h + (scroll % old.h);
      }
    }
    if (old?.items !== items || old?.h !== h) {
      previous.current = { items, h };
      setScroll(el.scrollTop);
    }
  }, [items, h, ref, initialTop, scroll, timeline]);
  const lastJump = useRef(0);
  useLayoutEffect(() => {
    const el = ref.current;
    if (!timeline || !height || !el || timeline.jump === lastJump.current || timeline.start < 0) {
      return;
    }
    lastJump.current = timeline.jump;
    el.scrollTop = timeline.start * h - (height - h) / 2;
    setScroll(el.scrollTop);
    move(items[timeline.start].key);
  }, [timeline, items, ref, h, height]);
  useLayoutEffect(() => {
    const clear = () => {
      if (!window.getSelection()?.toString()) {
        anchorAt(undefined);
      }
    };
    document.addEventListener('pointerup', clear);
    document.addEventListener('selectionchange', clear);
    return () => {
      document.removeEventListener('pointerup', clear);
      document.removeEventListener('selectionchange', clear);
    };
  }, []);
  const target = useRef<number | undefined>(undefined);
  useLayoutEffect(() => {
    if (target.current !== undefined) {
      ref.current?.querySelector<HTMLElement>('[data-index="' + target.current + '"]')?.focus({ preventScroll: true });
      target.current = undefined;
    }
  }, [focus, ref, scroll]);
  return (
    <div
      className={layout}
      data-single={!!single}
      data-phone={phone}
      data-timeline={!!timeline}
      data-fields={!!fields}
      style={{ '--field-width': fields?.name ? (phone ? '96px' : '138px') : '0px' } as React.CSSProperties}
    >
      {!phone && (
        <div className="apm-grid apm-head apm-note">
          <span>{timeline ? 'Time ↑' : 'Time ↓'}</span>
          {timeline && <span>Offset</span>}
          <span>Level</span>
          {!single && <span>Service</span>}
          <span>{fields ? 'Raw line' : 'Message'}</span>
          {fields && (
            <span className="field-value" title={fields.name}>
              {fields.name}
            </span>
          )}
        </div>
      )}
      <div
        ref={ref}
        role="list"
        aria-label={title}
        style={{ overflow: 'auto', overflowAnchor: 'none', flex: 1, scrollbarWidth: 'thin' }}
        onScroll={(e) => {
          const n = e.currentTarget.scrollTop;
          setScroll(n);
          onScroll?.(n);
        }}
      >
        <div style={{ position: 'relative', height: h * items.length }}>
          {indices.map((i) => {
            const item = items[i];
            if (!item) {
              return null;
            }
            const { row, key } = item;
            const level = row.labels[settings.levelLabel] || '';
            const service = row.labels[settings.serviceLabel];
            const when = Number.isFinite(row.ms) ? clock.format(row.ms) : '';
            const day = when ? date.format(row.ms) : '';
            const boundary =
              i > 0 && day && Number.isFinite(items[i - 1].row.ms) && date.format(items[i - 1].row.ms) !== day;
            const active = selected?.key === key;
            const offset = timeline && (row.ms - timeline.pivot) / 1000;
            return (
              <div
                key={key}
                className="apm-grid apm-event"
                data-index={i}
                data-current={active}
                data-start={timeline && timeline.start === i}
                role="listitem"
                aria-posinset={i + 1}
                aria-setsize={items.length}
                tabIndex={focused === i ? 0 : -1}
                style={{ top: h * i, height: h }}
                onFocus={() => move(key)}
                onPointerDown={() => anchorAt(i)}
                onClick={() => {
                  if (!window.getSelection()?.toString()) {
                    onSelect(item);
                  }
                }}
                onKeyDown={(e) => {
                  if (e.key === 'Enter') {
                    e.preventDefault();
                    onSelect(item);
                    return;
                  }
                  const n = {
                    ArrowUp: i - 1,
                    ArrowDown: i + 1,
                    Home: 0,
                    End: items.length - 1,
                    PageUp: i - page,
                    PageDown: i + page,
                  }[e.key];
                  const el = ref.current;
                  if (n === undefined || !el) {
                    return;
                  }
                  e.preventDefault();
                  const index = Math.max(0, Math.min(items.length - 1, n));
                  move(items[index].key);
                  el.scrollTop = Math.max((index + 1) * h - height, Math.min(index * h, el.scrollTop));
                  setScroll(el.scrollTop);
                  target.current = index;
                }}
              >
                <button
                  className="apm-sr"
                  tabIndex={-1}
                  aria-label={'Open details for ' + service + ' at ' + when}
                ></button>
                <span title={day + ' ' + when}>{when}</span>
                {offset !== undefined && (
                  <span style={{ color: 'var(--apm-muted)' }}>
                    {offset < 0 ? '−' : offset > 0 ? '+' : ''}
                    {Math.abs(offset).toFixed(3)} s
                  </span>
                )}
                <span
                  style={{
                    color: errors.includes(level)
                      ? 'var(--apm-hot)'
                      : /^warn/i.test(level)
                        ? 'var(--apm-warn)'
                        : 'var(--apm-muted)',
                  }}
                >
                  {level.toUpperCase()}
                </span>
                {!single && <span title={service}>{service}</span>}
                <span className="field-line">
                  {boundary && <strong>{day} · </strong>}
                  {timeline?.matches(row) && <strong style={{ color: 'var(--apm-action)' }}>Trace · </strong>}
                  {fields ? fields.render(row, i) : <Message raw={raw} line={row.line} />}
                </span>
                {fields && (
                  <>
                    <span className="field-value">{fields.value(i)}</span>
                    <button
                      title="Add to samples"
                      aria-label="Add to samples"
                      className="apm-link"
                      onKeyDown={(e) => e.stopPropagation()}
                      onClick={(e) => {
                        e.stopPropagation();
                        fields.add(row);
                      }}
                    >
                      +
                    </button>
                  </>
                )}
              </div>
            );
          })}
        </div>
      </div>
    </div>
  );
}
