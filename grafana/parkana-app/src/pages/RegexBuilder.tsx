import React, { useEffect, useMemo, useRef, useState } from 'react';
import { FieldType, PanelData, TimeRange } from '@grafana/data';
import { Button, Checkbox, Icon, Input, TextArea, useTheme2 } from '@grafana/ui';
import { execute, reason } from '../client';
import { Settings } from '../queries';
import { Capture, Options, tokens } from '../regex/engine';
import { logql } from '../regex/logql';
import { displayValue } from '../regex/units';
import { usePattern } from '../regex/usePattern';
import { Row, rows } from '../rows';
import { countLogs, Memory } from '../search';
import { FieldReader } from '../components/EventList';
import { QueryDefinition } from '../saved';

export interface FieldDraft {
  samples: Row[];
  examples: Row[];
  captures: Capture[];
  options: Options;
}
interface Props {
  enabled: boolean;
  settings: Settings;
  zone: string;
  range: TimeRange;
  scope: string;
  memory?: Memory;
  data?: PanelData;
  dirty: boolean;
}
interface Edit {
  index: number;
  draft: FieldDraft;
  rect: DOMRect;
  target: HTMLElement;
}

function useCount(settings: Settings, zone: string, range: TimeRange, expr: string) {
  const [result, set] = useState<{ expr: string; value: string; range: TimeRange }>();
  useEffect(() => {
    if (!expr) {
      return;
    }
    const controller = new AbortController();
    const timer = setTimeout(() => {
      const span = range.to.valueOf() - range.from.valueOf();
      execute(
        settings.datasourceUid,
        range,
        zone,
        { expr: countLogs(expr, span + 'ms'), queryType: 'instant' },
        controller.signal
      )
        .then((panel) => {
          const count = panel.series[0]?.fields.find((f) => f.type === FieldType.number)?.values[0] ?? 0;
          if (!controller.signal.aborted) {
            set({ expr, range, value: Number(count).toLocaleString() + ' matching lines in Parkana' });
          }
        })
        .catch((err) => {
          if (!controller.signal.aborted) {
            set({ expr, range, value: 'Count unavailable. ' + reason(err) });
          }
        });
    }, 350);
    return () => {
      clearTimeout(timer);
      controller.abort();
    };
  }, [settings, range, zone, expr]);
  return result?.expr === expr && result.range === range ? result.value : 'Counting matching lines…';
}

const sample = (line: string): Row => ({
  line,
  ms: 0,
  ns: '',
  labels: {},
  metadata: {},
  parsed: {},
  categorized: false,
});
const valid = (row: Row) => !!row.line.trim() && row.line.length <= 2000;
const limit = 'Choose up to 20 non-empty lines, each at most 2,000 characters.';
function initial(memory?: Memory): FieldDraft {
  const source = memory?.samples ?? memory?.saved?.samples?.map(sample) ?? [];
  return memory?.builder ?? { samples: source.filter(valid), examples: [], captures: [], options: { whole: true } };
}
function edited(draft: FieldDraft, index: number, c: Partial<Capture>) {
  return { ...draft, captures: draft.captures.map((x, i) => (i === index ? { ...x, ...c } : x)) };
}

function ValueTokens({
  row,
  pick,
  spans,
}: {
  row: Row;
  pick: (target: HTMLElement, start: number, end: number) => void;
  spans: number[][];
}) {
  const parts = useMemo(() => tokens(row.line), [row.line]);
  if (!parts.length) {
    return <>{row.line}</>;
  }
  return (
    <span
      onMouseUp={(e) => {
        const selected = window.getSelection();
        const target = e.currentTarget;
        if (
          !selected?.rangeCount ||
          selected.isCollapsed ||
          !target.contains(selected.anchorNode) ||
          !target.contains(selected.focusNode)
        ) {
          return;
        }
        const range = selected.getRangeAt(0);
        const before = range.cloneRange();
        before.selectNodeContents(target);
        before.setEnd(range.startContainer, range.startOffset);
        const start = before.toString().length;
        const end = start + range.toString().length;
        // Selecting the numeric portion of a measured value includes its unit.
        const measured = parts.find(
          (p) => p.start === start && p.end >= end && /^\d+(?:\.\d+)? ?[a-zA-Zµ]+$/.test(p.text)
        );
        pick(e.target as HTMLElement, start, measured?.end ?? end);
      }}
      onClick={(e) => {
        if (window.getSelection()?.toString()) {
          e.stopPropagation();
        }
      }}
    >
      {parts.map(({ text, start, end }) =>
        /[\p{L}\d_]/u.test(text) ? (
          <span
            key={start}
            role="button"
            data-value={/\d/.test(text) || /[=:]\s*["']?$/.test(row.line.slice(0, start))}
            tabIndex={0}
            aria-pressed={spans.some(([a, b]) => start >= a && end <= b)}
            onKeyDown={(e) => {
              if (e.key === 'Enter' || e.key === ' ') {
                e.stopPropagation();
                e.preventDefault();
                pick(e.currentTarget, start, end);
              }
            }}
            onClick={(e) => {
              e.stopPropagation();
              if (!window.getSelection()?.toString()) {
                pick(e.currentTarget, start, end);
              }
            }}
          >
            {text}
          </span>
        ) : (
          text
        )
      )}
    </span>
  );
}

export function useBuilder({ enabled, settings, zone, range, scope, memory, data, dirty }: Props) {
  const [saved, save] = useState(() => initial(memory));
  const [edit, setEdit] = useState<Edit>();
  const [note, setNote] = useState(memory?.samples?.some((row) => !valid(row)) ? limit : '');
  const [expanded, expand] = useState(false);
  const [paste, setPaste] = useState<string>();
  const [showQuery, show] = useState(false);
  const [active, activate] = useState(0);
  const [attempt, retry] = useState(0);
  const [copied, copy] = useState('');
  const theme = useTheme2();
  const dialog = useRef<HTMLDivElement>(null);
  const draft = edit?.draft ?? saved;
  const { samples, examples, captures, options } = draft;
  const pool = useMemo(() => (enabled && data ? rows(data).reverse() : []), [data, enabled]);
  const input = useMemo(() => {
    const observed = [...pool, ...samples].map((r) => r.line);
    const reserved = [
      settings.levelLabel,
      settings.serviceLabel,
      ...[...pool, ...samples, ...examples].flatMap((r) => [...Object.keys(r.labels), ...Object.keys(r.metadata)]),
    ];
    return {
      choices: {},
      lines: enabled ? examples.map((r) => r.line) : [],
      options: { ...options, observed, captures, reserved },
      pool: observed,
      attempt,
    };
  }, [settings, pool, samples, examples, captures, options, attempt, enabled]);
  const result = usePattern(enabled, input);
  const current = result?.input === input ? result : undefined;
  const pattern = current?.pattern;
  const preview = current?.preview;
  const chosen = edit?.index ?? active;
  const selection = captures[chosen];
  const part = pattern?.g.find((x) => x.at[0] === selection?.start && x.at[0] + x.v[0].length === selection?.end);
  const field = part?.name;
  const warning =
    current?.warning ??
    pattern?.problems[0] ??
    (preview?.wrong.length
      ? 'Check the position of ' +
        preview.wrong.join(', ') +
        '. A value was captured from a different part of the line.'
      : pattern && pattern.fields.length !== captures.length
        ? 'The pattern omits a field. Restore the ignored text or select a different value.'
        : '');
  const safe =
    !!pattern &&
    !!preview &&
    !warning &&
    !dirty &&
    pattern.ok.every(Boolean) &&
    pattern.fields.length === captures.length &&
    !!field;
  const ready = safe && !edit;
  const base = scope + logql(pattern ?? null);
  const parsed = scope + logql(pattern ?? null, true);
  const count = useCount(settings, zone, range, ready ? base : '');
  const query: QueryDefinition | undefined = ready
    ? {
        expr: parsed,
        samples: samples.map((r) => r.line),
        named: {
          base,
          parsed,
          fields: pattern.g
            .filter((x) => pattern.fields.includes(x.name))
            .map((x) => ({ name: x.name, numeric: x.num, unit: x.unit })),
        },
      }
    : undefined;
  const spans = new Map(preview?.matches.map((m) => [m.index, m.spans]));
  const sampleMatches = samples.filter((_, i) => spans.has(pool.length + i)).length;
  const sampleText = !!samples.length ? ' · ' + samples.length + (preview ? ' · ' + sampleMatches + ' match' : '') : '';
  const close = () => {
    edit?.target.focus({ preventScroll: true });
    setEdit(undefined);
  };
  const trigger = edit?.target;
  useEffect(() => {
    if (trigger?.matches(':focus-visible')) {
      dialog.current?.querySelector('input')?.focus({ preventScroll: true });
    }
  }, [trigger]);
  useEffect(() => {
    if (!edit) {
      return;
    }
    const dismiss = (e: KeyboardEvent) => {
      if (e.key === 'Escape') {
        e.preventDefault();
        edit.target.focus({ preventScroll: true });
        setEdit(undefined);
      }
      if (e.key === 'Tab' && dialog.current) {
        const controls = Array.from(dialog.current.querySelectorAll<HTMLElement>('input,select,button,summary')).filter(
          (node) => node.offsetHeight > 0 && !node.matches(':disabled')
        );
        const next = controls.indexOf(document.activeElement as HTMLElement) + (e.shiftKey ? -1 : 1);
        e.preventDefault();
        controls[(next + controls.length) % controls.length]?.focus();
      }
    };
    const outside = (e: PointerEvent) => {
      if (!dialog.current?.contains(e.target as Node)) {
        setEdit(undefined);
      }
    };
    document.addEventListener('keydown', dismiss);
    document.addEventListener('pointerdown', outside);
    return () => {
      document.removeEventListener('keydown', dismiss);
      document.removeEventListener('pointerdown', outside);
    };
  }, [edit]);
  function pick(row: Row, target: HTMLElement, start: number, end: number) {
    if (!valid(row)) {
      setNote(limit);
      return;
    }
    const same = saved.examples[0]?.line === row.line;
    const existing = same ? saved.captures.findIndex((c) => c.start === start && c.end === end) : -1;
    if (existing === -1 && same && saved.captures.some((c) => c.start < end && c.end > start)) {
      setNote('Select a value outside the existing fields.');
      return;
    }
    const next = same ? saved : { ...saved, examples: [row], captures: [], options: { whole: true } };
    const index = existing >= 0 ? existing : next.captures.length;
    const captures = existing >= 0 ? next.captures : [...next.captures, { start, end }];
    setNote('');
    show(false);
    setEdit({ index, draft: { ...next, captures }, rect: target.getBoundingClientRect(), target });
  }
  function add(...items: Row[]) {
    const next = Array.from(new Map([...saved.samples, ...items].map((row) => [row.line, row])).values());
    if (next.length > 20 || items.some((row) => !valid(row))) {
      setNote(limit);
      return;
    }
    save({ ...saved, samples: next });
    expand(true);
    setPaste(undefined);
    setNote('');
  }
  function editCapture(value: Partial<Capture>) {
    if (edit) {
      setEdit({ ...edit, draft: edited(draft, chosen, value) });
    }
  }
  const reader: FieldReader = {
    name: ready ? field : preview?.misses.length ? 'Preview' : undefined,
    render: (row, i) => (
      <ValueTokens row={row} pick={(target, start, end) => pick(row, target, start, end)} spans={spans.get(i) ?? []} />
    ),
    value: (i) => {
      if (preview?.misses.includes(i)) {
        return (
          <button
            className="apm-link"
            style={{ color: 'var(--apm-warn)', fontSize: 12 }}
            onKeyDown={(e) => e.stopPropagation()}
            onClick={(e) => {
              e.stopPropagation();
              add(pool[i]);
            }}
          >
            Miss · Include
          </button>
        );
      }
      if (!ready) {
        return null;
      }
      const text = preview.values[i]?.[field];
      return text ? displayValue(text, part?.unit) : '—';
    },
    add,
  };
  const measure = selection && examples[0]?.line.slice(selection.start, selection.end);
  const picked = part ?? result?.pattern?.g.find((x) => x.at[0] === selection?.start);
  const caption = chosen + 1 + ' of ' + captures.length + ' fields';
  const commit = () => {
    if (!safe || !edit) {
      return;
    }
    const next = edited(draft, chosen, { name: field, k: part.k });
    save(next);
    activate(chosen);
    close();
  };
  const picker = edit && (
    <div
      role="dialog"
      aria-label="Make field"
      ref={dialog}
      style={{
        position: 'fixed',
        left: Math.max(8, Math.min(window.innerWidth - 374, edit.rect.left - 24)),
        top: edit.rect.bottom + 244 < window.innerHeight ? edit.rect.bottom + 6 : undefined,
        bottom: edit.rect.bottom + 244 >= window.innerHeight ? window.innerHeight - edit.rect.top + 6 : undefined,
        width: 'min(366px,calc(100vw - 16px))',
        maxHeight: 'min(320px,60vh)',
        overflow: 'auto',
        padding: 12,
        borderRadius: 6,
        border: '1px solid var(--apm-edge)',
        zIndex: 1100,
        background: 'var(--apm-bg)',
        boxShadow: theme.shadows.z3,
      }}
      onKeyDown={(e) => {
        if (e.key === 'Enter' && e.target instanceof HTMLInputElement) {
          e.preventDefault();
          commit();
        }
      }}
    >
      <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: 8 }}>
        <div>
          <label htmlFor="capture">Field name</label>
          <Input
            id="capture"
            maxLength={64}
            value={selection.name ?? picked?.name ?? ''}
            onChange={(e) => editCapture({ name: e.currentTarget.value })}
          />
        </div>
        <div>
          <label htmlFor="capture-type">Type</label>
          <select
            id="capture-type"
            style={{
              display: 'block',
              width: '100%',
              height: 32,
              border: '1px solid var(--apm-edge)',
              borderRadius: 4,
              background: 'var(--apm-sub)',
              color: 'inherit',
            }}
            value={selection.k ?? picked?.k ?? ''}
            onChange={(e) => editCapture({ k: e.target.value })}
          >
            {picked?.fits.map((t) => (
              <option value={t.k} key={t.k}>
                {t.n}
              </option>
            ))}
            <option value="oneof">One of</option>
          </select>
        </div>
      </div>
      <details style={{ marginBlock: 8 }}>
        <summary style={{ cursor: 'pointer' }}>Pattern options</summary>
        <Checkbox
          label="Match the whole line"
          value={!!options.whole}
          onChange={(e) => setEdit({ ...edit, draft: { ...draft, options: { whole: e.currentTarget.checked } } })}
        />
        {picked && (
          <div className="apm-flex">
            {(['start', 'end'] as const).map((edge) => (
              <button
                key={edge}
                className="apm-link"
                onClick={() =>
                  setEdit({
                    ...edit,
                    draft: {
                      ...draft,
                      options: { ...options, whole: false, [edge]: options[edge] ? undefined : picked.key },
                    },
                  })
                }
              >
                {options[edge] ? 'Restore' : 'Ignore'} text {edge === 'start' ? 'before' : 'after'}
              </button>
            ))}
          </div>
        )}
      </details>
      {saved.captures.length > 0 && saved.examples[0]?.line !== examples[0]?.line && (
        <div className="apm-note">This replaces the pattern from the other line.</div>
      )}
      {warning && (
        <div role="status" style={{ color: 'var(--apm-warn)' }}>
          {warning}
        </div>
      )}
      <div className="apm-flex" style={{ marginTop: 8 }}>
        <span className="apm-note" style={{ flex: 1, overflowWrap: 'anywhere' }}>
          {!current ? 'Checking…' : measure}
        </span>
        <Button variant="secondary" fill="text" onClick={close}>
          Cancel
        </Button>
        <Button disabled={!safe} onClick={commit}>
          Make field
        </Button>
      </div>
    </div>
  );

  const controls = (
    <>
      <div className="apm-flex" style={{ borderBottom: '1px solid var(--apm-line)', minHeight: 34, gap: 8 }}>
        <button className="apm-link" aria-expanded={expanded} onClick={() => expand(!expanded)}>
          <Icon name={expanded ? 'angle-down' : 'angle-right'} /> Samples{sampleText}
        </button>
        <button
          className="apm-link"
          onClick={() => {
            expand(true);
            setPaste('');
          }}
        >
          Paste lines
        </button>
        {captures.length === 0 ? (
          <span className="apm-note apm-push">Select text or click a value to make a field.</span>
        ) : (
          <>
            {captures.length > 1 && (
              <button className="apm-link" onClick={() => activate((active + 1) % captures.length)}>
                {caption} ›
              </button>
            )}
            <button
              className="apm-link apm-push"
              onClick={() => {
                show(false);
                activate(0);
                setNote('');
                setEdit(undefined);
                save({ ...saved, examples: [], captures: [], options: { whole: true } });
              }}
            >
              Clear pattern
            </button>
          </>
        )}
      </div>
      {expanded && (
        <div
          style={{ background: 'var(--apm-sub)', padding: '8px 12px', maxHeight: 'min(40vh,340px)', overflowY: 'auto' }}
        >
          {paste !== undefined && (
            <div className="apm-flex">
              <div style={{ flex: '1 1 180px' }}>
                <TextArea
                  rows={2}
                  aria-label="Paste sample lines"
                  value={paste}
                  placeholder="One example per line"
                  onChange={(e) => setPaste(e.currentTarget.value)}
                />
              </div>
              <Button
                variant="secondary"
                onClick={() => add(...paste.split(/\r?\n/).filter(Boolean).map(sample))}
                disabled={!paste.trim()}
              >
                Add lines
              </Button>
              <button className="apm-link" onClick={() => setPaste(undefined)}>
                Cancel
              </button>
            </div>
          )}
          {samples.map((row, i) => {
            const values = preview?.values[pool.length + i];
            const used = examples.some((r) => r.line === row.line);
            return (
              <div
                className="apm-flex"
                style={{ minHeight: 34, paddingBlock: 4, borderBottom: '1px solid var(--apm-line)' }}
                key={i}
              >
                <span
                  className="field-line"
                  style={{
                    font: '13px/20px var(--apm-mono)',
                    whiteSpace: 'pre-wrap',
                    overflowWrap: 'anywhere',
                    flex: '1 1 320px',
                  }}
                >
                  <ValueTokens
                    row={row}
                    pick={(target, start, end) => pick(row, target, start, end)}
                    spans={spans.get(pool.length + i) ?? []}
                  />
                </span>
                {preview && (
                  <span
                    className="apm-note"
                    style={{ color: values ? 'var(--apm-text)' : 'var(--apm-warn)', overflowWrap: 'anywhere' }}
                  >
                    {values ? 'Match' : 'No match'}
                    {values &&
                      pattern?.g
                        .filter((x) => x.name && values[x.name])
                        .map((x) => (
                          <span key={x.name}>
                            {' '}
                            · {x.name}={displayValue(values[x.name], x.unit)}
                          </span>
                        ))}
                  </span>
                )}
                {preview && !values && !!examples.length && !used && (
                  <button
                    className="apm-link"
                    disabled={examples.length >= 20}
                    onClick={() => save({ ...saved, examples: [...saved.examples, row] })}
                  >
                    Fit pattern
                  </button>
                )}
                <Button
                  aria-label="Remove sample"
                  icon="times"
                  size="sm"
                  variant="secondary"
                  fill="text"
                  onClick={() =>
                    save({
                      ...saved,
                      samples: samples.filter((_, j) => j !== i),
                      examples: examples.filter((x, j) => j === 0 || x.line !== row.line),
                    })
                  }
                />
              </div>
            );
          })}
          <span className="apm-note">
            {!samples.length ? 'Use + on a row to add it. ' : ''}Samples stay in memory unless you include them when
            saving.
          </span>
        </div>
      )}
      {note && <div role="status">{note}</div>}
      {!edit && warning && (
        <div role="status" style={{ color: 'var(--apm-warn)' }}>
          {warning}{' '}
          <button className="apm-link" onClick={() => retry((n) => n + 1)}>
            Retry
          </button>
        </div>
      )}
      {!edit && !!captures.length && !current && (
        <span role="status" className="apm-note">
          Checking pattern…
        </span>
      )}
      {picker}
    </>
  );
  const actions = ready && (
    <>
      <strong>{count}</strong>
      <span className="apm-note">
        {preview.matches.filter((m) => m.index < pool.length).length} of {pool.length} loaded
      </span>
      <button className="apm-link" onClick={() => show(!showQuery)}>
        {showQuery ? 'Hide' : 'Show'} query
      </button>
    </>
  );
  const details = ready && showQuery && (
    <div style={{ maxHeight: 154, overflow: 'auto' }}>
      <pre style={{ whiteSpace: 'pre-wrap', overflowWrap: 'anywhere' }}>{parsed}</pre>
      <div className="apm-flex">
        {Object.entries({ 'Copy regex': pattern.named, 'Copy LogQL': parsed }).map(([label, text]) => (
          <button
            key={label}
            className="apm-link"
            onClick={() =>
              navigator.clipboard.writeText(text).then(
                () => copy('Copied'),
                () => copy('Select and copy the text.')
              )
            }
          >
            {label}
          </button>
        ))}
        <span role="status">{copied}</span>
      </div>
    </div>
  );
  return {
    reader,
    controls,
    actions,
    details,
    query,
    saved,
    field: ready ? field : undefined,
    blocked: !!edit || (!!captures.length && !ready),
  };
}
