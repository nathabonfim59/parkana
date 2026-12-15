import React from 'react';
import { fireEvent, render, screen } from '@testing-library/react';
import { EventList, itemsFor } from './EventList';
import { defaults } from '../queries';
import { Row } from '../rows';

jest.mock('@grafana/runtime', () => ({}));
function sample(i: number): Row {
  return {
    line: JSON.stringify({ message: '<b>ok</b>', i }),
    ms: i,
    ns: String(i * 1000000),
    labels: { service_name: 'cart', level: 'error' },
    metadata: {},
    parsed: {},
    categorized: true,
  };
}
const props = { settings: defaults, zone: 'utc', title: 'Logs', raw: false, phone: false };
test('windowed rows retain keyboard navigation, duplicate identity and the original line', () => {
  const items = itemsFor(Array.from({ length: 5000 }, (_, i) => sample(Math.floor(i / 2))));
  const select = jest.fn();
  const { container, rerender } = render(<EventList {...props} onSelect={select} items={items} />);
  expect(items[0].key).not.toEqual(items[1].key);
  expect(screen.getAllByRole('listitem').length).toBeLessThan(50);
  const first = screen.getAllByRole('listitem')[0];
  expect(first).toHaveTextContent('<b>ok</b>');
  expect(first.querySelector('b')).toBeNull();
  fireEvent.keyDown(first, { key: 'End' });
  expect(document.activeElement).toHaveAttribute('aria-posinset', '5000');
  expect(select).not.toHaveBeenCalled();
  fireEvent.keyDown(document.activeElement!, { key: 'Enter' });
  expect(select).toHaveBeenCalledWith(items[4999]);
  rerender(<EventList {...props} raw single onSelect={select} items={items} />);
  expect(container.textContent).toContain(items[4999].row.line);
  expect(container.textContent).not.toContain('cart');
});
test('refresh inserts at the top and preserves an offset when scrolled down', () => {
  const old = [sample(2), sample(1), sample(0)];
  const renderRows = (rows: Row[]) => <EventList {...props} items={itemsFor(rows)} onSelect={jest.fn()} />;
  const { rerender } = render(renderRows(old));
  const el = screen.getByRole('list');
  rerender(renderRows([sample(3), ...old]));
  expect(el.scrollTop).toBe(0);
  fireEvent.scroll(el, { target: { scrollTop: 31 } });
  rerender(renderRows([sample(4), sample(3), ...old]));
  expect(el.scrollTop).toBe(59);
});

test('timeline marks verified peers, uses signed seconds and holds the first event on prepend', () => {
  const items = itemsFor([sample(0), sample(15000), sample(15050)]);
  const timeline = { pivot: 15000, start: 1, jump: 0, matches: (row: Row) => row.ms === 15050 };
  const select = jest.fn();
  const { rerender } = render(<EventList {...props} timeline={timeline} items={items} onSelect={select} />);
  expect(screen.getByText('−15.000 s')).toBeVisible();
  expect(screen.getByText('+0.050 s')).toBeVisible();
  expect(screen.getAllByText(/Trace ·/)).toHaveLength(1);
  rerender(
    <EventList
      {...props}
      timeline={{ ...timeline, start: 2 }}
      items={[...itemsFor([sample(-100)]), ...items]}
      onSelect={select}
    />
  );
  expect(screen.getByRole('list').scrollTop).toBe(28);
});
