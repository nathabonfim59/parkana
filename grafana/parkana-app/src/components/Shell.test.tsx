import React from 'react';
import { act, render } from '@testing-library/react';
import { Refresh, refreshIntervals } from './Shell';

jest.mock('@grafana/runtime', () => ({
  config: { minRefreshInterval: '10s' },
  locationService: { getSearch: () => new URLSearchParams('refresh=10s') },
}));

test('dashboard refresh intervals respect the configured lower bound', () => {
  expect(refreshIntervals('30s').slice(0, 2)).toEqual(['30s', '1m']);
  expect(refreshIntervals('45s')[0]).toBe('1m');
  expect(refreshIntervals('5s')[0]).toBe('5s');
});
test('timer pauses on absolute ranges, inactive tabs and in-flight refreshes', () => {
  jest.useFakeTimers();
  const visibility = jest.spyOn(document, 'visibilityState', 'get').mockReturnValue('visible');
  const refresh = jest.fn();
  const view = (moving = true, busy = false) => (
    <Refresh busy={busy} refresh={refresh} cancel={jest.fn()} moving={moving} />
  );
  try {
    const { rerender, unmount } = render(view());
    const interval = () =>
      act(() => {
        jest.advanceTimersByTime(10000);
      });
    interval();
    expect(refresh).toHaveBeenCalledTimes(1);
    visibility.mockReturnValue('hidden');
    interval();
    visibility.mockReturnValue('visible');
    rerender(view(false));
    interval();
    rerender(view(true, true));
    interval();
    expect(refresh).toHaveBeenCalledTimes(1);
    rerender(view());
    interval();
    unmount();
    interval();
    expect(refresh).toHaveBeenCalledTimes(2);
  } finally {
    visibility.mockRestore();
    jest.useRealTimers();
  }
});
