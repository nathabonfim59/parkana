import { getBackendSrv } from '@grafana/runtime';
import { fromEvent, lastValueFrom, takeUntil } from 'rxjs';
import { reason } from './client';
import { literalRegex, list, quoteLogQL, Settings } from './queries';
import { compare, identity, Read, Row, Slice } from './rows';

export interface Gap extends Slice {
  service: string;
  message: string;
  blocked?: boolean;
  capped?: boolean;
}
interface Task extends Slice {
  service: string;
}
const maxLines = 1000;
const pageLimit = 5000;

// Every interval is half-open in milliseconds. A capped response can only
// establish coverage through the last *complete* millisecond on that side.
export function complete(task: Task, rows: Row[]) {
  const gaps: Gap[] = [];
  if (rows.length < maxLines) {
    return { rows, gaps };
  }
  const forward = task.direction === 'forward';
  const edge = forward ? rows[rows.length - 1].ms : rows[0].ms;
  let cut = forward ? edge : edge + 1;
  const stuck = forward ? cut === task.from : cut === task.to;
  if (stuck) {
    gaps.push({
      ...task,
      from: edge,
      to: edge + 1,
      blocked: true,
      message: 'Too many lines in one millisecond. Some are missing and cannot be loaded.',
    });
    cut += forward ? 1 : -1;
  }
  const rest = { ...task, ...(forward ? { from: cut } : { to: cut }) };
  if (rest.to > rest.from) {
    gaps.push({ ...rest, capped: true, message: 'Reached the 1,000 line limit. Load the next part of this gap.' });
  }
  return { rows: rows.filter((row) => (forward ? row.ms < edge : row.ms > edge)), gaps };
}

export class Timeline {
  from: number;
  to: number;
  services: string[];
  rows: Row[] = [];
  gaps: Gap[] = [];
  trimmed = false;
  private next = { forward: 20000, backward: 15000 };
  constructor(
    readonly pivot: number,
    services: string[],
    private label: string
  ) {
    this.from = pivot - 15000;
    this.to = pivot + 20000;
    this.services = [...new Set(services)];
  }

  initial(services = this.services): Task[] {
    const middle = Math.min(this.to, Math.max(this.from, this.pivot));
    return services
      .flatMap((service) => [
        { service, from: this.from, to: middle, direction: 'backward' as const },
        { service, from: middle, to: this.to, direction: 'forward' as const },
      ])
      .filter((task) => task.to > task.from);
  }

  remove(service: string) {
    this.services = this.services.filter((name) => name !== service);
    this.rows = this.rows.filter((row) => row.labels[this.label] !== service);
    this.gaps = this.gaps.filter((gap) => gap.service !== service);
  }

  // Keep successful reads beyond a capped edge for retry. The displayed
  // interval ends at the first unfinished millisecond across all services.
  window() {
    let { from, to } = this;
    for (const gap of this.gaps) {
      if (!gap.capped) {
        continue;
      }
      if (gap.direction === 'forward') {
        to = Math.min(to, gap.from);
      } else {
        from = Math.max(from, gap.to);
      }
    }
    return { from, to, rows: this.rows.filter((r) => r.ms >= from && r.ms < to) };
  }

  extend(direction: Slice['direction']) {
    const pending = this.gaps.filter((g) => g.capped && g.direction === direction);
    if (pending.length) {
      return pending;
    }
    const size = this.next[direction];
    const forward = direction === 'forward';
    const from = forward ? this.to : this.from - size;
    const to = forward ? this.to + size : this.from;
    return this.services.map((service) => ({ service, from, to, direction }));
  }

  async request(read: Read, tasks: Task[], signal: AbortSignal) {
    const output: Array<{ rows: Row[]; gaps: Gap[] }> = [];
    let index = 0;
    const worker = async () => {
      while (index < tasks.length) {
        signal.throwIfAborted();
        const task = tasks[index++];
        const expr = '{' + this.label + '=' + quoteLogQL(task.service) + '}';
        try {
          output.push(complete(task, await read(expr, task, maxLines)));
        } catch (error) {
          signal.throwIfAborted();
          output.push({ rows: [], gaps: [{ ...task, message: reason(error) }] });
        }
      }
    };
    await Promise.all(Array.from({ length: Math.min(tasks.length, this.label === 'service_name' ? 6 : 3) }, worker));
    signal.throwIfAborted();
    const previousFrom = this.from;
    const previousTo = this.to;
    this.gaps = this.gaps.filter((gap) => !tasks.includes(gap));
    for (const task of tasks) {
      if (!this.services.includes(task.service)) {
        this.services.push(task.service);
      }
      this.from = Math.min(this.from, task.from);
      this.to = Math.max(this.to, task.to);
    }
    // Index by occurrence within one response. Overlapping reads may
    // repeat a row, while one response may contain several real copies.
    const unique = new Map<string, Row>();
    function merge(batch: Row[]) {
      const counts = new Map<string, number>();
      for (const row of batch) {
        const key = identity(row);
        const n = counts.get(key) ?? 0;
        unique.set(key + ':' + n, row);
        counts.set(key, n + 1);
      }
    }
    merge(this.rows);
    for (const result of output) {
      this.gaps.push(...result.gaps);
      merge(result.rows);
    }
    this.rows = Array.from(unique.values()).sort(compare);
    const incoming = output.reduce((n, r) => n + r.rows.length, 0);
    const earlier = this.from < previousFrom;
    const later = this.to > previousTo;
    const size = Math.max(
      1000,
      Math.min(300000, Math.round(((this.to - this.from) * 100) / Math.max(this.rows.length, 1)))
    );
    for (const dir of ['forward', 'backward'] as const) {
      if ((dir === 'forward' && earlier) || (dir === 'backward' && later)) {
        continue;
      }
      this.next[dir] = incoming ? size : Math.min(300000, this.next[dir] * 2);
    }
    if (this.rows.length > pageLimit) {
      this.trimmed = true;
      if (earlier) {
        this.to = this.rows[pageLimit].ms;
      } else if (later) {
        this.from = this.rows[this.rows.length - pageLimit - 1].ms + 1;
      } else {
        // Keep the area around the pivot when several services were added.
        const byDistance = [...this.rows].sort((a, b) => Math.abs(a.ms - this.pivot) - Math.abs(b.ms - this.pivot));
        const radius = Math.abs(byDistance[pageLimit].ms - this.pivot);
        this.from = Math.max(this.from, this.pivot - radius + 1);
        this.to = Math.min(this.to, this.pivot + radius);
      }
      if (this.to <= this.from) {
        // Even a single millisecond can exceed the page cap across services.
        const ms = earlier ? previousFrom - 1 : later ? previousTo : this.pivot;
        this.from = ms;
        this.to = ms + 1;
        this.gaps = [
          {
            service: 'All services',
            from: ms,
            to: ms + 1,
            direction: 'forward',
            blocked: true,
            message: 'More than 5,000 lines in one millisecond. Narrow the service selection.',
          },
        ];
        this.rows = [];
      }
      this.rows = this.rows.filter((row) => row.ms >= this.from && row.ms < this.to);
      this.gaps = this.gaps
        .map((gap) => ({ ...gap, from: Math.max(gap.from, this.from), to: Math.min(gap.to, this.to) }))
        .filter((gap) => gap.to > gap.from);
    }
  }
}

interface Series {
  metric: Record<string, string>;
  values: Array<[number, string]>;
}
export interface Strip {
  name: string;
  bytes: number[];
  errors: number[];
}
export async function volume(settings: Settings, pivot: number, signal: AbortSignal, names?: string[]) {
  const { serviceLabel, levelLabel, datasourceUid } = settings;
  const limit = 2000;
  const suggestions = names?.length === 0;
  const start = Math.floor(pivot / 30000) * 30000 - (suggestions ? 30000 : 900000);
  const matcher =
    names?.length === 1
      ? '=' + quoteLogQL(names[0])
      : '=~' + quoteLogQL(names?.length ? names.map(literalRegex).join('|') : '.+');
  const response = await lastValueFrom(
    getBackendSrv()
      .fetch<{ data: { result: Series[] } }>({
        url: '/api/datasources/proxy/uid/' + datasourceUid + '/loki/api/v1/index/volume_range',
        params: {
          query: '{' + serviceLabel + matcher + ', ' + levelLabel + '=~".*"}',
          start: start / 1000,
          end: start / 1000 + (suggestions ? 90 : 1800),
          targetLabels: serviceLabel + ',' + levelLabel,
          step: 30,
          limit,
        },
        showErrorAlert: false,
      })
      .pipe(takeUntil(fromEvent(signal, 'abort')))
  );
  const strips = new Map<string, Strip>();
  const counts = Array<number>(60).fill(0);
  const errors = list(settings.errorValues);
  for (const series of response.data.data.result) {
    const name = series.metric[serviceLabel];
    const strip = strips.get(name) ?? { name, bytes: Array(60).fill(0), errors: Array(60).fill(0) };
    for (const [ts, value] of series.values) {
      const i = Math.floor((ts * 1000 - start) / 30000);
      if (i < 0 || i >= 60) {
        continue;
      }
      counts[i]++;
      strip.bytes[i] += Number(value);
      if (errors.includes(series.metric[levelLabel])) {
        strip.errors[i] += Number(value);
      }
    }
    strips.set(name, strip);
  }
  return { strips, start, partial: counts.map((count) => count >= limit) };
}
