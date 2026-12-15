export const defaults = {
  datasourceUid: '',
  serviceLabel: 'service_name',
  levelLabel: 'level',
  errorValues: 'error, fatal',
  traceKeys: 'trace_id, traceID',
  requestKeys: 'request_id, requestID',
  durationField: '',
  durationUnit: '',
  parser: 'json',
  converter: 'none',
  uploadDelay: 12,
  folderUid: '',
};

export type Settings = typeof defaults;

export function list(text: string) {
  return text
    .split(',')
    .map((value) => value.trim())
    .filter(Boolean);
}

export function validate(s: Settings) {
  if (!/^[\w-]+$/.test(s.datasourceUid)) {
    return 'Select a Loki data source connected to Parkana.';
  }
  for (const name of [s.serviceLabel, s.levelLabel, ...(s.durationField ? [s.durationField] : [])]) {
    if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(name)) {
      return 'Label and field names must start with a letter or underscore and contain only letters, digits and underscores.';
    }
  }
  if (s.levelLabel === s.serviceLabel) {
    return 'Choose different labels for service and level.';
  }
  if (!list(s.errorValues).length) {
    return 'Enter at least one error level.';
  }
  if (!['json', 'logfmt'].includes(s.parser) || !['none', 'duration_seconds'].includes(s.converter)) {
    return 'Choose a supported duration parser and conversion.';
  }
  if (!['', 'ms', 's', 'none'].includes(s.durationUnit)) {
    return 'Select a duration unit.';
  }
  if (!Number.isFinite(s.uploadDelay) || s.uploadDelay < 0) {
    return 'Upload delay must be zero or more minutes.';
  }
  return '';
}

// Grafana expands variables even inside quoted LogQL strings.
export function quoteLogQL(value: string) {
  return JSON.stringify(value).replaceAll('$', '\\x24');
}

export function literalRegex(value: string) {
  return value.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
}

export interface Query {
  expr: string;
  queryType: 'instant' | 'range';
  maxLines?: number;
  direction?: 'forward' | 'backward';
}

export function queries(s: Settings, spanMs: number, service?: string): Record<string, Query> {
  const issue = validate(s);
  if (issue) {
    throw new Error(issue);
  }
  const name = s.serviceLabel + (service ? '=' + quoteLogQL(service) : '=~".+"');
  const matcher = list(s.errorValues).map(literalRegex).join('|');
  const all = `{${name}}`;
  const errors = `{${name}, ${s.levelLabel}=~${quoteLogQL(matcher)}}`;
  const count = (selector: string, instant: boolean, group: string): Query => ({
    expr: `sum by (${group}) (count_over_time(${selector}[${instant ? spanMs + 'ms' : '$__auto'}]))`,
    queryType: instant ? 'instant' : 'range',
  });
  const result: Record<string, Query> = {
    total: count(all, true, s.serviceLabel),
    errors: count(errors, true, s.serviceLabel),
    trend: count(errors, false, s.serviceLabel),
    levels: count(all, false, s.levelLabel),
  };
  if (service) {
    result.latest = { expr: errors, queryType: 'range', maxLines: 5 };
    if (s.durationField) {
      const unwrap = s.converter === 'none' ? s.durationField : `duration_seconds(${s.durationField})`;
      result.duration = {
        expr: `quantile_over_time(0.95, ${all} | ${s.parser} | drop __error__ | unwrap ${unwrap} | __error__="" [$__auto]) by ()`,
        queryType: 'range',
      };
    }
  } else {
    result.volume = count(all, false, s.serviceLabel);
  }
  return result;
}

export function logsPerMinute(lines: number, elapsedMs: number) {
  return (60000 * lines) / elapsedMs;
}
