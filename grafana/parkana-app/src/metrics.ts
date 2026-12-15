import { createDataFrame, DataFrame, FieldType, PanelData } from '@grafana/data';
import { colors } from '@grafana/ui';
import { Results, totals } from './client';
import { list, logsPerMinute, Settings } from './queries';

type Samples = Map<number, number>;
function samples(panel: PanelData | undefined, label: string) {
  const series = new Map<string, Samples>();
  for (const frame of panel?.series ?? []) {
    const time = frame.fields.find((f) => f.type === FieldType.time);
    for (const field of frame.fields) {
      if (!time || field.type !== FieldType.number) {
        continue;
      }
      const name = field.labels?.[label] || 'unknown';
      const points = series.get(name) ?? new Map<number, number>();
      for (let i = 0; i < frame.length; i++) {
        if (Number.isFinite(field.values[i])) {
          points.set(time.values[i], field.values[i]);
        }
      }
      series.set(name, points);
    }
  }
  return series;
}

// The Loki backend can align evaluations to its own step grid. Use the
// returned grid and omit the evaluation whose window ends at the start.
export function grid(start: number, end: number, step: number, sample = start) {
  const first = sample + (Math.floor((start - sample) / step) + 1) * step;
  const times: number[] = [];
  for (let t = first; t <= end; t += step) {
    times.push(t);
  }
  return times;
}

function frame(name: string, times: number[], values: Array<number | null>, color: string): DataFrame {
  return createDataFrame({
    fields: [
      { name: 'Time', type: FieldType.time, values: times },
      {
        name,
        type: FieldType.number,
        values,
        config: { displayName: name, color: { mode: 'fixed', fixedColor: color } },
      },
    ],
  });
}

export function share(total: number, errors?: number) {
  return total > 0 && errors !== undefined ? (errors / total) * 100 : null;
}

// Grafana 13.3 features/logs/logsModel.ts LogLevelColor is internal.
export function levelColor(label: string, errors: string[], dark: boolean) {
  if (errors.includes(label)) {
    return colors[4];
  }
  switch (label.toLowerCase()) {
    case 'critical':
    case 'crit':
    case 'fatal':
    case 'panic':
      return colors[7];
    case 'error':
    case 'err':
      return colors[4];
    case 'warn':
    case 'warning':
      return colors[1];
    case 'info':
      return colors[5];
    case 'debug':
      return dark ? '#9e9e9e' : '#696969';
    case 'trace':
      return colors[2];
    default:
      return dark ? '#8e8e8e' : '#bdc4cd';
  }
}

export function metrics(result: Results, s: Settings, service?: string, dark = true) {
  const { range, panels, rules, step } = result;
  const start = range.from.valueOf();
  const end = range.to.valueOf();
  const totalsByName = totals(panels.total, s.serviceLabel);
  const errors = totals(panels.errors, s.serviceLabel);
  const trend = samples(panels.trend, s.serviceLabel);
  const volume = samples(panels.volume, s.serviceLabel);
  const levels = samples(panels.levels, s.levelLabel);
  const duration = samples(panels.duration, '');
  const anchor = [levels, volume, trend, duration]
    .flatMap((data) => Array.from(data.values()))
    .find((values) => values.size)
    ?.keys()
    .next().value;
  const times = grid(start, end, step, anchor);
  const countAt = (points: Samples | undefined, t: number) => points?.get(t) ?? 0;
  const totalAt = (name: string, t: number) =>
    service
      ? Array.from(levels.values()).reduce((n, points) => n + countAt(points, t), 0)
      : countAt(volume.get(name), t);
  const cutoff = result.fetched - s.uploadDelay * 60000;
  const errorAt = (name: string, t: number) => {
    if (!panels.trend || totalAt(name, t) <= 0) {
      return undefined;
    }
    return trend.get(name)?.get(t) ?? (t <= cutoff ? 0 : undefined);
  };
  // LogQL evaluates the entire lookback even when it begins before the range.
  const rate = (count: number | undefined, t: number) =>
    count === undefined && t > cutoff ? null : logsPerMinute(count ?? 0, step);
  const errorLevels = list(s.errorValues);
  const levelSeries = Array.from(levels, ([label, points]) => {
    const aggregate = !!panels.latest && !service;
    const color = aggregate ? 'blue' : levelColor(label, errorLevels, dark);
    return frame(
      aggregate ? 'Logs/min' : label,
      times,
      times.map((t) => rate(points.get(t), t)),
      color
    );
  });
  const ratio =
    service && panels.trend && panels.levels
      ? [
          frame(
            'Error share',
            times,
            times.map((t) => share(totalAt(service, t), errorAt(service, t))),
            'red'
          ),
        ]
      : [];
  const latency = Array.from(duration.values())
    .filter((points) => times.some((t) => points.has(t)))
    .map((points) =>
      frame(
        'p95',
        times,
        times.map((t) => points.get(t) ?? null),
        'blue'
      )
    );
  const halves = [start, start + (end - start) / 2, end];
  const halvesTimes = [0, 1].map((i) =>
    times.filter((t) => t - step >= halves[i] && t <= halves[i + 1] && t <= cutoff)
  );
  const names = new Set([...totalsByName.keys(), ...errors.keys(), ...volume.keys(), ...trend.keys()]);
  const rows = Array.from(names, (name) => {
    const total = totalsByName.get(name);
    const n = panels.errors ? (errors.get(name) ?? 0) : undefined;
    const firing = rules?.filter((rule) => rule.service === name).length;
    const spark = times.map((t) => {
      const value = errorAt(name, t);
      return value === undefined ? null : logsPerMinute(value, step);
    });
    const rates = halvesTimes.map((windows) => {
      if (!panels.volume || windows.length < 2) {
        return null;
      }
      let sum = 0;
      for (const t of windows) {
        const count = errorAt(name, t);
        if (count === undefined) {
          return null;
        }
        sum += logsPerMinute(count, step);
      }
      return sum / windows.length;
    });
    const change = rates[0] === null || rates[1] === null ? null : rates[1] - rates[0];
    return {
      name,
      change,
      firing,
      errors: n,
      share: share(total ?? 0, n),
      rate: total === undefined ? null : logsPerMinute(total, end - start),
      spark,
    };
  }).sort(
    (a, b) =>
      Number(!!b.firing) - Number(!!a.firing) || (b.errors ?? 0) - (a.errors ?? 0) || a.name.localeCompare(b.name)
  );
  return { rows, levelSeries, ratio, latency, times, halvesTimes };
}

export type ServiceRow = ReturnType<typeof metrics>['rows'][number];
