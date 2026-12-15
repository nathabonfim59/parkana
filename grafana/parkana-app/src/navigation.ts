import { dateTime, dateTimeFormat, rangeUtil, RawTimeRange, TimeRange } from '@grafana/data';
import { config } from '@grafana/runtime';
import { Query } from './queries';

export const id = 'parkana-apm-app';
export const base = '/a/' + id;
export const logo = () => config.appSubUrl + '/public/plugins/' + id + '/img/logo.svg';

export function timeParams(raw: RawTimeRange, timezone: string) {
  return new URLSearchParams({ from: String(raw.from.valueOf()), to: String(raw.to.valueOf()), timezone });
}

export function parseRange(params: URLSearchParams, timeZone: string) {
  const parse = (text: string) => (/^\d+$/.test(text) ? dateTime(Number(text)) : text);
  const raw = { from: parse(params.get('from') || 'now-1h'), to: parse(params.get('to') || 'now') };
  const range = rangeUtil.convertRawToRange(raw, timeZone);
  if (!(range?.to?.valueOf() > range?.from?.valueOf())) {
    throw new Error('Invalid time range. Choose a start before the end.');
  }
  return range;
}

export function format(time: number, timeZone: string) {
  return dateTimeFormat(time, { timeZone, format: 'YYYY-MM-DD HH:mm:ss' });
}

export function displayZone(zone: string) {
  return zone === 'browser' ? Intl.DateTimeFormat().resolvedOptions().timeZone : zone === 'utc' ? 'UTC' : zone;
}

export function rangeCaption({ from, to }: TimeRange, timeZone: string) {
  const start = from.valueOf();
  const end = to.valueOf();
  const fmt = (ms: number, pattern: string) => dateTimeFormat(ms, { timeZone, format: pattern });
  const sameYear = fmt(start, 'YYYY') === fmt(end, 'YYYY');
  const short = sameYear && end - start < 86400000;
  const clock = end - start < 60000 ? 'HH:mm:ss' : 'HH:mm';
  const date = (sameYear ? 'D MMM ' : 'D MMM YYYY ') + clock;
  return fmt(start, date) + ' to ' + fmt(end, short ? clock : date) + ' ' + displayZone(timeZone);
}

export function bounds(range: TimeRange, timeZone: string) {
  const a = format(range.from.valueOf(), timeZone);
  const b = format(range.to.valueOf(), timeZone);
  const zone = displayZone(timeZone);
  return `${a} to ${a.slice(0, 10) === b.slice(0, 10) ? b.slice(11) : b} ${zone}`;
}

export function explore(uid: string, range: TimeRange, query: Query, timezone: string) {
  const pane = {
    datasource: uid,
    queries: [{ ...query, refId: 'A', datasource: { type: 'loki', uid }, editorMode: 'code' }],
    range: { from: String(range.from.valueOf()), to: String(range.to.valueOf()) },
  };
  return (
    config.appSubUrl +
    '/explore?' +
    new URLSearchParams({ schemaVersion: '1', panes: JSON.stringify({ parkana: pane }), timezone })
  );
}
