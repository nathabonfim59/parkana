import React from 'react';
import { Alert, Button, EmptyState, LoadingPlaceholder, Stack } from '@grafana/ui';
import { Results, unconfirmed } from '../client';
import { format } from '../navigation';

export interface QueryState {
  loading: boolean;
  data?: Results;
  error?: string;
}

export function QueryStatus({
  state,
  retry,
  cancel,
  description,
}: {
  state: QueryState;
  retry: () => void;
  cancel: () => void;
  description: string;
}) {
  const { data, error, loading } = state;
  const entries = Object.entries(data?.problems ?? {}).filter(([key]) => key !== 'alerts');
  const problems = entries.filter(([, value]) => value !== unconfirmed);
  const unsure = entries.filter(([, value]) => value === unconfirmed).map(([key]) => key);
  const quiet = error === unconfirmed || unsure.length > 0;
  const retryButton = (
    <Button variant="secondary" size="sm" onClick={retry}>
      Retry
    </Button>
  );
  return (
    <div aria-live="polite">
      {loading && data && <span className="apm-sr">Refreshing {description}</span>}
      {loading && !data && (
        <Stack alignItems="center">
          <LoadingPlaceholder text={'Loading ' + description + '…'} />
          <Button variant="secondary" size="sm" onClick={cancel}>
            Cancel
          </Button>
        </Stack>
      )}
      {quiet && (
        <div className="apm-note">
          {unconfirmed} {unsure.join(', ')} {retryButton}
        </div>
      )}
      {error && error !== unconfirmed && (
        <Alert
          severity={data ? 'warning' : 'error'}
          title={
            data
              ? 'Refresh failed. Showing results from ' + format(data.fetched, data.timeZone) + '.'
              : 'Could not load logs'
          }
        >
          {error} {retryButton}
        </Alert>
      )}
      {!error && !loading && !data && (
        <EmptyState variant="not-found" message="Query cancelled" button={retryButton} hideImage />
      )}
      {data?.problems.alerts && (
        <Alert severity="info" title="Alert status unavailable. You can still inspect logs.">
          {data.problems.alerts} {retryButton}
        </Alert>
      )}
      {problems.length > 0 && (
        <Alert severity="warning" title="Some queries failed. Showing available results.">
          {problems.map(([key, message]) => (
            <div key={key}>
              {key} · {message}
            </div>
          ))}
          {retryButton}
        </Alert>
      )}
    </div>
  );
}
