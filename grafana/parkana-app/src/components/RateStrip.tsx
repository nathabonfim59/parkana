import React, { useState } from 'react';
import { AbsoluteTimeRange } from '@grafana/data';
import { css } from '@emotion/css';
import { format } from '../navigation';

interface Props {
  values: Array<number | null>;
  ceiling?: number;
  times: number[];
  step: number;
  zone: string;
  cutoff: number;
  hot?: boolean;
  label: string;
  onZoom?: (range: AbsoluteTimeRange) => void;
}

const strip = css({
  flex: 1,
  position: 'relative',
  display: 'flex',
  height: 24,
  alignItems: 'end',
  gap: 1,
  '& i': { flex: 1, pointerEvents: 'none' },
  '& output': {
    position: 'absolute',
    zIndex: 4,
    right: 0,
    bottom: '100%',
    fontSize: 12,
    lineHeight: '16px',
    padding: '4px 8px',
    background: 'var(--apm-bg)',
    border: '1px solid var(--apm-edge)',
    borderRadius: 4,
    whiteSpace: 'nowrap',
    color: 'var(--apm-text)',
  },
});

export function RateStrip({ values, ceiling, times, step, zone, cutoff, hot, label, onZoom }: Props) {
  const [cursor, point] = useState<number>();
  const [start, drag] = useState<number>();
  const index = (e: React.PointerEvent) => {
    const b = e.currentTarget.getBoundingClientRect();
    return Math.max(0, Math.min(times.length - 1, Math.floor((times.length * (e.clientX - b.left)) / b.width)));
  };
  if (!times.length) {
    return null;
  }
  const max = ceiling ?? Math.max(1, ...values.map((v) => v ?? 0));
  const i = Math.min(cursor ?? 0, times.length - 1);
  const tip =
    format(times[i] - step, zone).slice(11) +
    ' to ' +
    format(times[i], zone).slice(11) +
    ' · ' +
    (values[i] == null ? 'No sample' : values[i]?.toFixed(1) + '/min');
  const recent = Math.min(100, Math.max(0, (100 * (times[times.length - 1] - cutoff)) / (times.length * step)));
  return (
    <div
      className={strip}
      role="slider"
      aria-label={label}
      tabIndex={0}
      aria-valuemin={0}
      aria-valuemax={times.length - 1}
      aria-valuenow={i}
      aria-valuetext={tip}
      style={{ cursor: onZoom ? 'crosshair' : 'help', touchAction: onZoom ? 'pan-y' : undefined }}
      onFocus={() => point(i)}
      onBlur={() => point(undefined)}
      onKeyDown={(e) => {
        const next = { Home: 0, End: times.length - 1, ArrowLeft: i - 1, ArrowRight: i + 1 }[e.key];
        if (next !== undefined) {
          e.preventDefault();
          point(Math.max(0, Math.min(times.length - 1, next)));
        }
      }}
      onPointerDown={(e) => {
        if (onZoom) {
          e.currentTarget.setPointerCapture(e.pointerId);
          drag(index(e));
        }
      }}
      onPointerMove={(e) => point(index(e))}
      onPointerLeave={() => point(undefined)}
      onPointerCancel={() => drag(undefined)}
      onPointerUp={(e) => {
        const end = index(e);
        if (start !== undefined && end !== start) {
          onZoom?.({ from: times[Math.min(start, end)] - step, to: times[Math.max(start, end)] });
        }
        drag(undefined);
      }}
    >
      {values.map((v, j) => (
        <i
          key={times[j]}
          style={{
            height: v ? Math.max(6, (v * 100) / max) + '%' : 0,
            background: hot ? 'var(--apm-hot)' : 'var(--apm-action)',
            outline:
              cursor !== undefined && j >= Math.min(start ?? i, i) && j <= Math.max(start ?? i, i)
                ? '1px solid var(--apm-text)'
                : undefined,
          }}
        />
      ))}
      {!!recent && (
        <span
          style={{
            position: 'absolute',
            inset: '0 0 0 auto',
            width: recent + '%',
            background: 'repeating-linear-gradient(-45deg,transparent 0 4px,var(--apm-muted) 4px 5px)',
            pointerEvents: 'none',
          }}
        />
      )}
      {cursor !== undefined && <output>{tip}</output>}
    </div>
  );
}
