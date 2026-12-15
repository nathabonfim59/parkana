import { build } from './engine';
import { preview } from './preview';
import { logql } from './logql';

test('a loaded preview line captures the customer, including when it equals the year', () => {
  const lines = [
    '2026-12-14T13:31:05Z error sending to customer 1234',
    '2026-12-14T13:32:05Z error sending to customer 9876',
  ];
  const options = { start: build(lines)!.g.at(-1)!.key };
  const pattern = build(lines, {}, options)!;
  const pool = [
    '2026-12-14T13:33:05Z error sending to customer 2026',
    '2026-12-14T13:33:05Z error sending to customer unavailable',
  ];
  const result = preview({ lines, pool, choices: {}, options, pattern });
  expect(result.matches).toEqual([{ index: 0, spans: [[pool[0].length - 4, pool[0].length]] }]);
  expect(result.misses).toEqual([1]);
  expect(result.wrong).toEqual([]);
  expect(
    preview({ lines, pool, choices: {}, options, pattern: { ...pattern, js: /(?<customer>\d+)/ } }).wrong
  ).toContain('customer');
});
test('labels, reserved names, duplicate names and invalid names are corrected', () => {
  const lines = ['x=5 y=7 z=12 w=16'];
  const variables = build(lines)!.g.filter((part) => part.num);
  const choices = Object.fromEntries(
    variables.map((v, i) => [v.key, { name: ['service_name', '__error__', '0.abc', '0.abc'][i] }])
  );
  const p = build(lines, choices, { reserved: ['service_name'] })!;
  expect(p.fields).toEqual(['service_name_2', '__error___2', '_0_abc', '_0_abc_2']);
  expect(logql(p)).not.toContain('| regexp');
  expect(logql(p, true)).toContain('| regexp');
});

test('choosing the second identical number checks its span and rejects collisions', () => {
  const lines = ['a=12 b=12'];
  const captures = [{ start: 7, end: 9, name: 'second' }];
  const options = { captures, whole: true };
  const pattern = build(lines, {}, options)!;
  expect(pattern.fields).toEqual(['second']);
  const pool = ['a=31 b=32', 'a=13 b=unavailable'];
  const result = preview({ lines, choices: {}, options, pattern, pool });
  expect(result.wrong).toEqual([]);
  expect(result.values[0]).toEqual({ second: '32' });
  expect(result.values[1]).toBeUndefined();
  expect(build(lines, {}, { ...options, reserved: ['second'] })?.problems).toHaveLength(1);
  expect(build(lines, {}, { captures: [{ start: 2, end: 4, name: 'second' }, ...captures] })?.problems).toHaveLength(1);
  expect(build(lines, {}, { captures: [{ start: 2, end: 4, name: '9bad' }] })?.problems).toHaveLength(1);
});
