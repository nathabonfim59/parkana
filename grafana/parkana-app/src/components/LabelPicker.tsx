import React, { useMemo } from 'react';
import { TimeRange } from '@grafana/data';
import { getBackendSrv } from '@grafana/runtime';
import { Combobox, MultiCombobox } from '@grafana/ui';
import { Settings } from '../queries';

interface Props {
  settings: Settings;
  range: TimeRange;
  level?: boolean;
  label?: string;
  exclude?: string[];
}
type Selection =
  | { multiple: true; value: string[]; onChange: (names: string[]) => void }
  | { multiple?: false; value: string; onChange: (name: string) => void };

export function LabelPicker(props: Props & Selection) {
  const { settings, range, level, label } = props;
  const key = level ? settings.levelLabel : settings.serviceLabel;
  const start = range.from.valueOf(),
    end = range.to.valueOf();
  // Cache each lookup for this picker and range. A failed lookup still
  // leaves custom entry available, and the next opening retries it.
  const lookup = useMemo(() => {
    let pending: Promise<string[]> | undefined;
    return () =>
      (pending ??= getBackendSrv()
        .get<{ data: string[] }>(
          '/api/datasources/proxy/uid/' + settings.datasourceUid + '/loki/api/v1/label/' + key + '/values',
          { start: start + '000000', end: end + '000000' },
          undefined,
          { showErrorAlert: false }
        )
        .then((result) => result.data ?? [])
        .catch(() => {
          pending = undefined;
          return [];
        }));
  }, [key, settings.datasourceUid, start, end]);
  const options = async (text: string) => {
    const names = (await lookup())
      .filter((name) => name && !props.exclude?.includes(name))
      .map((value) => ({ value, label: value }));
    if (level) {
      names.unshift({ value: '@errors', label: 'Errors' });
    }
    return names.filter((o) => o.label.toLowerCase().includes(text.toLowerCase()));
  };
  const shared = {
    id: level ? 'level' : 'service',
    'aria-label': label ?? (level ? 'Level' : 'Service'),
    placeholder: label ?? (level ? 'All levels' : 'All services'),
    createCustomValue: true,
    isClearable: true as const,
    options,
  };
  if (props.multiple) {
    return (
      <MultiCombobox
        {...shared}
        width={36}
        value={props.value.map((value) => ({ value, label: value }))}
        onChange={(items) => props.onChange(items.map((o) => o.value))}
      />
    );
  }
  return (
    <Combobox
      {...shared}
      width={level ? 20 : 30}
      value={
        props.value ? { value: props.value, label: level && props.value === '@errors' ? 'Errors' : props.value } : null
      }
      onChange={(item: { value: string } | null) => props.onChange(item?.value ?? '')}
    />
  );
}
