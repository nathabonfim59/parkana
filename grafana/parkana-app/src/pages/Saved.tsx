import React, { useState, useEffect } from 'react';
import { config, locationService } from '@grafana/runtime';
import {
  Alert,
  Button,
  Checkbox,
  EmptyState,
  Field,
  Input,
  LinkButton,
  Icon,
  LoadingPlaceholder,
  Modal,
  Stack,
  Text,
} from '@grafana/ui';
import { reason } from '../client';
import { Settings } from '../queries';
import { navigate } from '../search';
import { canWrite, dashboardPath, listSaved, openSaved, QueryDefinition, saveQuery, Saved } from '../saved';

function loadSaved(s: Settings, saved: Saved) {
  const params = new URLSearchParams({ ds: s.datasourceUid });
  const current = locationService.getSearch();
  for (const key of ['timezone', 'from', 'to']) {
    const value = current.get(key);
    if (value) {
      params.set(key, value);
    }
  }
  const f = saved.filters;
  if (f && !f.raw) {
    for (const name of f.services) {
      params.append('service', name);
    }
    for (const key of ['key', 'value', 'level', 'contains'] as const) {
      if (f[key]) {
        params.set(key, f[key]);
      }
    }
  }
  navigate('logs', params, {
    expr: f?.raw ? saved.expr : undefined,
    named: saved.named,
    private: !!saved.named,
    saved,
  });
}

export function SaveButton({
  settings: s,
  query,
  original,
  disabled,
}: {
  settings: Settings;
  query: QueryDefinition;
  original?: Saved;
  disabled?: boolean;
}) {
  const [open, set] = useState(false);
  const [title, rename] = useState(original?.title ?? '');
  const [busy, pending] = useState(false);
  const [includeSamples, include] = useState(false);
  const [error, fail] = useState('');
  const [done, saved] = useState('');
  const create = canWrite('dashboards:create');
  const write = original && canWrite('dashboards:write');
  if (!create && !write) {
    return null;
  }
  async function save(copy: boolean) {
    pending(true);
    fail('');
    try {
      const uid = await saveQuery(
        s,
        title.trim(),
        { ...query, samples: includeSamples ? query.samples : undefined },
        copy ? undefined : original
      );
      saved(uid);
    } catch (err) {
      fail(
        (err as { status?: number })?.status === 409 ? 'This dashboard changed. Reload it or save a copy.' : reason(err)
      );
    } finally {
      pending(false);
    }
  }
  return (
    <>
      <Button
        variant="secondary"
        disabled={disabled}
        onClick={() => {
          set(true);
          include(false);
          saved('');
          fail('');
        }}
      >
        Save query
      </Button>
      <Modal title="Save query" isOpen={open} onDismiss={() => set(false)}>
        {done ? (
          <Stack direction="column">
            <Text>Saved to Grafana.</Text>
            <Stack>
              <Button
                onClick={() =>
                  openSaved(s, done)
                    .then((d) => loadSaved(s, d))
                    .catch((e) => fail(reason(e)))
                }
              >
                Open saved query
              </Button>
              <LinkButton variant="secondary" href={config.appSubUrl + dashboardPath(done)}>
                Open dashboard
              </LinkButton>
            </Stack>
          </Stack>
        ) : (
          <>
            <p>
              Anyone who can read the {s.folderUid || 'General'} folder can see this query and any included samples.
            </p>
            <Field label="Query name" htmlFor="saved-title">
              <Input id="saved-title" value={title} onChange={(e) => rename(e.currentTarget.value)} />
            </Field>
            {!!query.samples?.length && (
              <Checkbox
                value={includeSamples}
                onChange={(e) => include(e.currentTarget.checked)}
                label={'Include ' + query.samples.length + ' sample lines in this dashboard'}
              />
            )}
            <details style={{ marginBlock: 12 }}>
              <summary>Query details</summary>
              <pre style={{ whiteSpace: 'pre-wrap', overflowWrap: 'anywhere' }}>{query.expr}</pre>
            </details>
            <Stack wrap="wrap">
              {write && (
                <Button disabled={busy || !title.trim() || !!error} onClick={() => save(false)}>
                  Update query
                </Button>
              )}
              {create && (
                <Button disabled={busy || !title.trim()} onClick={() => save(true)}>
                  {original ? 'Save a copy' : 'Save'}
                </Button>
              )}
              {error && original && (
                <Button
                  variant="secondary"
                  onClick={() =>
                    openSaved(s, original.uid)
                      .then((d) => loadSaved(s, d))
                      .catch((e) => fail(reason(e)))
                  }
                >
                  Reload query
                </Button>
              )}
              <Button variant="secondary" onClick={() => set(false)}>
                Cancel
              </Button>
            </Stack>
          </>
        )}
        {error && <Alert title={error} severity="warning" />}
      </Modal>
    </>
  );
}

function SavedRow({ settings, uid, title }: { settings: Settings; uid: string; title: string }) {
  const [query, set] = useState<Saved>();
  const [error, fail] = useState('');
  const [busy, load] = useState(false);
  const [expanded, expand] = useState(false);
  async function read(open: boolean) {
    if (busy) {
      return;
    }
    if (!open) {
      expand(!expanded);
      if (expanded || query) {
        return;
      }
    }
    fail('');
    load(true);
    try {
      const saved = await openSaved(settings, uid);
      if (open) {
        loadSaved(settings, saved);
      } else {
        set(saved);
      }
    } catch (e) {
      fail(reason(e));
    } finally {
      load(false);
    }
  }
  return (
    <div role="listitem" style={{ borderBottom: '1px solid var(--apm-line)', paddingBlock: 6 }}>
      <div className="apm-flex" style={{ minHeight: 36, gap: '4px 16px' }}>
        <button
          className="apm-link"
          data-saved-title
          style={{
            flex: '1 1 270px',
            textAlign: 'left',
            overflowWrap: 'anywhere',
            color: 'var(--apm-text)',
            fontWeight: 500,
            fontSize: 14,
          }}
          disabled={busy}
          onClick={() => read(true)}
          onKeyDown={(e) => {
            if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
              e.preventDefault();
              const titles = Array.from(
                e.currentTarget.closest('[role=list]')!.querySelectorAll<HTMLButtonElement>('[data-saved-title]')
              );
              titles[titles.indexOf(e.currentTarget) + (e.key === 'ArrowDown' ? 1 : -1)]?.focus();
            }
          }}
        >
          {title}
        </button>
        <button className="apm-link" onClick={() => read(true)} disabled={busy}>
          Open in Logs <Icon name="angle-right" />
        </button>
        <button className="apm-link" onClick={() => read(false)} disabled={busy} aria-expanded={expanded}>
          Query details <Icon name={expanded ? 'angle-up' : 'angle-down'} />
        </button>
        <a className="apm-link" href={config.appSubUrl + dashboardPath(uid)}>
          Open dashboard
        </a>
      </div>
      {busy && <span role="status">Loading query…</span>}
      {error && (
        <div role="status" style={{ color: 'var(--apm-warn)' }}>
          {error}
        </div>
      )}
      {expanded && query && (
        <div style={{ paddingBlock: 6 }}>
          <div>Services · {query.filters?.services.join(', ') || (query.filters?.raw ? 'See LogQL' : 'All')}</div>
          <pre style={{ whiteSpace: 'pre-wrap', overflowWrap: 'anywhere', margin: 0 }}>{query.expr}</pre>
        </div>
      )}
    </div>
  );
}

export function SavedPage({ settings }: { settings: Settings }) {
  const [results, set] = useState<Awaited<ReturnType<typeof listSaved>>>();
  const [error, fail] = useState('');
  const [retry, refresh] = useState(0);
  const [filter, search] = useState('');
  useEffect(() => {
    let closed = false;
    listSaved(settings)
      .then((rows) => {
        if (!closed) {
          set(rows);
          fail('');
        }
      })
      .catch((err) => {
        if (!closed) {
          fail(reason(err));
        }
      });
    return () => {
      closed = true;
    };
  }, [settings, retry]);

  const matches = results?.filter((d) => d.title.toLowerCase().includes(filter.trim().toLowerCase()));
  return (
    <>
      <div className="apm-flex" style={{ paddingBlock: 12, borderBottom: '1px solid var(--apm-line)' }}>
        <h1 className="apm-title">Saved queries</h1>
        <span className="apm-note">
          {settings.folderUid || 'General'}
          {results && ' · ' + results.length}
        </span>
        <div style={{ flex: '1 1 150px', marginLeft: 'auto', maxWidth: 280 }}>
          <Input
            aria-label="Search saved queries"
            prefix={<Icon name="search" />}
            placeholder="Search saved queries"
            value={filter}
            onChange={(e) => search(e.currentTarget.value)}
            onKeyDown={(e) => {
              if (e.key === 'Escape') {
                search('');
              }
            }}
          />
        </div>
        <Button variant="secondary" icon="sync" onClick={() => refresh(retry + 1)}>
          Refresh
        </Button>
        <Button variant="secondary" fill="text" onClick={() => navigate('logs', new URLSearchParams())}>
          Search logs
        </Button>
      </div>
      {error && (
        <Alert title={error} severity="warning">
          <Button onClick={() => refresh(retry + 1)}>Retry</Button>
        </Alert>
      )}
      {!error && !results && <LoadingPlaceholder text="Loading saved queries…" />}
      {results?.length === 0 && <EmptyState hideImage message="No saved queries in this folder." variant="not-found" />}
      {results?.length === 1000 && <Text color="warning">Showing the first 1,000 dashboards.</Text>}
      {!!results?.length && !matches?.length && (
        <EmptyState
          hideImage
          message="No saved queries match this search."
          variant="not-found"
          button={<Button onClick={() => search('')}>Clear search</Button>}
        />
      )}
      <div role="list" aria-label="Saved queries">
        {matches?.map((d) => (
          <SavedRow key={d.uid + retry} settings={settings} uid={d.uid} title={d.title} />
        ))}
      </div>
    </>
  );
}
