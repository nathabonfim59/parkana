import React, { useState } from 'react';
import { AppPluginMeta, PluginConfigPageProps } from '@grafana/data';
import { config, DataSourcePicker, getBackendSrv } from '@grafana/runtime';
import { Alert, Button, Field, Input, Combobox, Stack } from '@grafana/ui';
import { reason, verifyDatasource } from '../client';
import { base, id } from '../navigation';
import { defaults, Settings, validate } from '../queries';

export function canConfigure(role: string, permissions?: Record<string, boolean>) {
  return role === 'Admin' && permissions?.['plugins.app:write'] !== false;
}

const inputs = [
  ['serviceLabel', 'Service label'],
  ['levelLabel', 'Level label'],
  ['errorValues', 'Error levels', 'Enter exact, comma-separated values.'],
  ['uploadDelay', 'Upload delay in minutes', 'Recent logs may still arrive during this period.'],
  ['durationField', 'Duration field', 'Leave blank to skip the p95 chart.'],
  ['traceKeys', 'Trace keys', 'Separate keys with commas.'],
  ['requestKeys', 'Request keys', 'Separate keys with commas.'],
  ['folderUid', 'Saved query folder UID', 'Leave blank to use the General folder.'],
] as const;

export function ConfigPage({ plugin }: PluginConfigPageProps<AppPluginMeta<Settings>>) {
  const [settings, set] = useState({ ...defaults, ...plugin.meta.jsonData });
  const [pending, setPending] = useState(false);
  const [error, setError] = useState('');
  const [success, setSuccess] = useState('');
  const { orgRole, permissions } = config.bootData.user;
  if (!canConfigure(orgRole, permissions)) {
    return <Alert severity="info" title="Ask a Grafana administrator to configure Parkana." />;
  }
  function change(update: Partial<Settings>) {
    set({ ...settings, ...update });
    setSuccess('');
    setError('');
  }
  async function save(event: React.SyntheticEvent) {
    event.preventDefault();
    setError('');
    setSuccess('');
    const problem = validate(settings);
    if (problem) {
      setError(problem);
      return;
    }
    setPending(true);
    try {
      const version = await verifyDatasource(settings.datasourceUid, AbortSignal.timeout(10000));
      if (settings.folderUid) {
        await getBackendSrv().get('/api/folders/' + encodeURIComponent(settings.folderUid));
      }
      await getBackendSrv().post('/api/plugins/' + id + '/settings', {
        enabled: true,
        pinned: plugin.meta.pinned,
        jsonData: settings,
      });
      setSuccess('Saved. Connected to Parkana ' + version + '.');
    } catch (error) {
      setError('Could not verify and save settings. ' + reason(error));
    } finally {
      setPending(false);
    }
  }
  return (
    <form onSubmit={save} style={{ maxWidth: 720 }}>
      <fieldset disabled={pending}>
        <Field
          label="Loki data source"
          description="Choose the Loki data source that points to Parkana."
          htmlFor="parkana-loki"
        >
          <DataSourcePicker
            inputId="parkana-loki"
            type="loki"
            noDefault
            current={settings.datasourceUid || null}
            disabled={pending}
            onChange={(ds) => change({ datasourceUid: ds.uid })}
          />
        </Field>
        {inputs.map(([key, label, description]) => (
          <React.Fragment key={key}>
            <Field label={label} description={description} htmlFor={key}>
              <Input
                id={key}
                type={key === 'uploadDelay' ? 'number' : 'text'}
                min={0}
                step="any"
                value={settings[key]}
                onChange={(e) =>
                  change({ [key]: key === 'uploadDelay' ? Number(e.currentTarget.value) : e.currentTarget.value })
                }
              />
            </Field>
            {key === 'durationField' && settings.durationField && (
              <Stack wrap="wrap">
                {(
                  [
                    ['parser', 'Duration parser', ['json', 'logfmt']],
                    ['converter', 'Duration conversion', ['none', 'duration_seconds']],
                    ['durationUnit', 'Duration unit', ['ms', 's', 'none']],
                  ] as const
                ).map(([name, title, options]) => (
                  <Field key={name} label={title} htmlFor={name}>
                    <Combobox
                      id={name}
                      value={
                        settings[name] ||
                        (settings.converter === 'duration_seconds'
                          ? 's'
                          : settings.durationField.endsWith('_ms')
                            ? 'ms'
                            : 'none')
                      }
                      disabled={pending}
                      options={options.map((value) => ({ label: value, value }))}
                      onChange={(choice) => change({ [name]: choice.value })}
                    />
                  </Field>
                ))}
              </Stack>
            )}
          </React.Fragment>
        ))}
        {error && <Alert title={error} severity="error" />}
        {success && (
          <Alert title={success} severity="success">
            <a href={config.appSubUrl + base + '/services'}>Open Parkana</a>
          </Alert>
        )}
        <Button type="submit" disabled={pending}>
          {pending ? 'Testing…' : 'Save and test'}
        </Button>
      </fieldset>
    </form>
  );
}
