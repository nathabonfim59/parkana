import React, { useEffect, useState } from 'react';
import { FieldType } from '@grafana/data';
import { css } from '@emotion/css';
import { displayZone, format } from '../navigation';
import { Alert, Button, Combobox, Field, Input, LinkButton, Modal, Stack, Text } from '@grafana/ui';
import { alertLink, calculations, Condition, metric, ruleTitle } from '../alerts';
import { execute, reason, unconfirmed } from '../client';
import { Settings } from '../queries';
import { absolute } from '../rows';
import { canWrite, QueryDefinition } from '../saved';
import { classify } from '../search';

interface Props {
  settings: Settings;
  zone: string;
  query: QueryDefinition;
  disabled?: boolean;
  field?: string;
}
export function AlertButton(props: Props) {
  const [show, set] = useState(false);
  if (!canWrite('alert.rules:create') || classify(props.query.expr) === 'unknown') {
    return null;
  }
  return (
    <>
      <Button
        data-field-action={!!props.field}
        variant={props.field ? 'primary' : 'secondary'}
        size={props.field ? 'sm' : 'md'}
        disabled={props.disabled}
        onClick={() => set(true)}
      >
        {props.field ? 'Create alert on ' + props.field : 'Create alert'}
      </Button>
      {show && <AlertForm {...props} close={() => set(false)} />}
    </>
  );
}
interface Preview {
  end: number;
  current?: number;
  minutes: number[];
  suggest?: number;
}

const formStyle = css({
  display: 'flex',
  flexDirection: 'column',
  gap: 12,
  '& .condition': { display: 'flex', gap: 8, alignItems: 'center', flexWrap: 'wrap' },
  '& pre': { whiteSpace: 'pre-wrap', overflowWrap: 'anywhere', maxHeight: 144, overflowY: 'auto', marginTop: 8 },
  '& summary': { cursor: 'pointer', fontWeight: 500 },
  '@media(max-width:500px)': {
    '& .condition': { display: 'grid', gridTemplateColumns: 'minmax(0,1fr)' },
    '& .condition > *': { maxWidth: '100%' },
  },
});
function AlertForm({ settings: s, zone, query: q, field, close }: Props & { close: () => void }) {
  const fields = q.named?.fields ?? [];
  const numeric = fields.filter((f) => f.numeric);
  const [condition, change] = useState<Condition>({
    calculation: field ? (numeric.some((f) => f.name === field) ? 'max' : 'distinct') : 'count',
    field: field ?? fields[0]?.name ?? '',
    split: '',
    minutes: 5,
  });
  const [customTitle, setTitle] = useState<string>();
  const [manual, edit] = useState<string>();
  const [result, set] = useState<Preview>();
  const [warning, fail] = useState('');
  const [loading, load] = useState(false);
  const [attempt, run] = useState(0);
  const { calculation, minutes, split } = condition;
  const passthrough = classify(q.expr) === 'metric';
  const count = calculation === 'count';
  const unit = !count && calculation !== 'distinct' ? fields.find((f) => f.name === condition.field)?.unit : undefined;
  const emptyZero = !passthrough && (count || calculation === 'distinct');
  const expr = metric(q, condition);
  const threshold = manual ?? String(count && !passthrough ? 10 : (result?.suggest ?? 10));
  const value = Number(threshold);
  const title = customTitle ?? ruleTitle(q, condition, threshold);
  const path = alertLink(s, q, condition, value, title);
  const ready = !!title.trim() && !!threshold.trim() && Number.isFinite(value);
  function update(next: Partial<Condition>) {
    change({ ...condition, ...next });
    run(0);
    set(undefined);
    fail('');
    load(false);
  }
  useEffect(() => {
    if (!attempt) {
      return;
    }
    const ctrl = new AbortController();
    const timer = setTimeout(() => {
      ctrl.abort();
      load(false);
      fail('Preview took too long. You can still continue.');
    }, 5000);
    const end = Date.now() - s.uploadDelay * 60000;
    async function preview() {
      const [series, now] = await Promise.all(
        (['range', 'instant'] as const).map((queryType) =>
          execute(
            s.datasourceUid,
            absolute(end - (queryType === 'range' ? 3600000 : minutes * 60000), end),
            zone,
            { expr, queryType },
            ctrl.signal
          )
        )
      );
      if (ctrl.signal.aborted) {
        return;
      }
      const byMinute = new Map<number, number>();
      for (const frame of series.series) {
        const time = frame.fields.find((f) => f.type === FieldType.time);
        const values = frame.fields.find((f) => f.type === FieldType.number);
        if (!time || !values) {
          continue;
        }
        for (let i = 0; i < frame.length; i++) {
          const n = values.values[i],
            t = time.values[i];
          if (Number.isFinite(n) && t > end - 3600000 && t <= end) {
            byMinute.set(t, Math.max(n, byMinute.get(t) ?? -Infinity));
          }
        }
      }
      const points = [...byMinute.values()];
      if (emptyZero) {
        while (points.length < 60) {
          points.push(0);
        }
      }
      points.sort((a, b) => a - b);
      const n = points.length;
      const median = n ? (points[Math.floor(n / 2)] + points[Math.floor((n - 1) / 2)]) / 2 : 0;
      const latest = now.series
        .flatMap((frame) => frame.fields.find((f) => f.type === FieldType.number)?.values ?? [])
        .filter(Number.isFinite);
      set({
        end,
        minutes: points,
        suggest: n ? Math.ceil(median * 1.5) : undefined,
        current: latest.length ? Math.max(...latest) : emptyZero ? 0 : undefined,
      });
    }
    preview()
      .catch((e) => {
        if (!ctrl.signal.aborted) {
          fail(reason(e));
        }
      })
      .finally(() => {
        clearTimeout(timer);
        if (!ctrl.signal.aborted) {
          load(false);
        }
      });
    return () => {
      clearTimeout(timer);
      ctrl.abort();
    };
  }, [attempt, expr, zone, minutes, s.datasourceUid, s.uploadDelay, emptyZero]);
  return (
    <Modal title="Create alert" isOpen onDismiss={close}>
      <div className={formStyle}>
        <Field label="Rule name" htmlFor="rule-name">
          <Input id="rule-name" value={title} onChange={(e) => setTitle(e.currentTarget.value)} />
        </Field>
        <div className="condition">
          <Text>
            {passthrough
              ? 'Alert when the query value'
              : fields.length
                ? 'Alert when the'
                : 'Alert when the line count'}
          </Text>
          {passthrough ? null : fields.length ? (
            <Combobox
              aria-label="Calculation"
              width={20}
              options={Object.entries(calculations)
                .filter(([key]) => numeric.length || key === 'count' || key === 'distinct')
                .map(([value, label]) => ({ value, label }))}
              value={calculation}
              onChange={(o) => {
                const k = o.value as Condition['calculation'];
                update({
                  calculation: k,
                  field:
                    k === 'count' || k === 'distinct' || numeric.some((f) => f.name === condition.field)
                      ? condition.field
                      : numeric[0].name,
                });
              }}
            />
          ) : null}
          {!count && (
            <Combobox
              aria-label="Field"
              width={20}
              value={condition.field}
              options={(calculation === 'distinct' ? fields : numeric).map((f) => ({ value: f.name }))}
              onChange={(o) => update({ field: o.value })}
            />
          )}
          <Stack alignItems="center">
            <Text>in the last</Text>
            <Combobox
              width={18}
              aria-label="Window"
              options={[1, 5, 10, 15, 30, 60].map((n) => ({ value: n, label: n + (n === 1 ? ' minute' : ' minutes') }))}
              value={minutes}
              onChange={(o) => update({ minutes: o.value })}
            />
          </Stack>
          <Stack alignItems="center">
            <Text>is above</Text>
            <Input
              width={14}
              type="number"
              aria-label="Threshold"
              value={threshold}
              onChange={(e) => edit(e.currentTarget.value)}
            />
            {unit && <Text>{unit}</Text>}
          </Stack>
        </div>
        {!!fields.length && (
          <Stack alignItems="center" wrap="wrap">
            <Text>Check</Text>
            <Combobox
              aria-label="Check separately"
              width={34}
              value={split || '@all'}
              options={[
                { value: '@all', label: 'All lines together' },
                ...fields.map((f) => ({ value: f.name, label: 'Separately for each ' + f.name })),
              ]}
              onChange={(o) => update({ split: o.value === '@all' ? '' : o.value })}
            />
          </Stack>
        )}
        {split && <Text>Only the 100 highest values are checked. Preview shows the highest value across groups.</Text>}
        <Text variant="bodySmall" color="secondary">
          Allow {s.uploadDelay} minutes for uploads. No data is OK. This alert cannot detect missing ingestion.
        </Text>
        <Stack wrap="wrap" alignItems="center">
          <Button
            variant="secondary"
            disabled={loading}
            onClick={() => {
              load(true);
              fail('');
              set(undefined);
              run(attempt + 1);
            }}
          >
            {loading ? 'Checking…' : 'Preview last hour'}
          </Button>
          {loading && (
            <Button
              variant="secondary"
              fill="text"
              onClick={() => {
                run(0);
                load(false);
              }}
            >
              Cancel preview
            </Button>
          )}
          {result && (
            <div role="status">
              <strong>
                Current value · {result.current === undefined ? 'No data' : result.current + (unit ? ' ' + unit : '')}
              </strong>
              {threshold.trim() && Number.isFinite(value) && !!result.minutes.length && (
                <>
                  {' '}
                  · Above {threshold} in {result.minutes.filter((n) => n > value).length} of {result.minutes.length}{' '}
                  sampled minutes
                </>
              )}
              <div>
                <Text color="secondary" variant="bodySmall">
                  Evaluated through {format(result.end, zone)} {displayZone(zone)}
                </Text>
              </div>
            </div>
          )}
        </Stack>
        <details>
          <summary>Show expression</summary>
          <pre>{expr}</pre>
        </details>
        {warning === unconfirmed ? (
          <Text color="secondary">{warning}</Text>
        ) : (
          warning && <Alert severity="warning" title={warning} />
        )}
        {!path && (
          <Alert severity="warning" title="This rule exceeds the 6 KB link limit. Copy the expression into Grafana." />
        )}
        <Text>Choose an evaluation group and notification contact in Grafana, then review and save the rule.</Text>
      </div>
      <Modal.ButtonRow
        leftItems={
          <Button variant="secondary" fill="text" onClick={() => navigator.clipboard.writeText(expr)}>
            Copy expression
          </Button>
        }
      >
        {ready && path ? (
          <LinkButton href={path}>Continue in Grafana</LinkButton>
        ) : (
          <Button disabled>Continue in Grafana</Button>
        )}
      </Modal.ButtonRow>
    </Modal>
  );
}
