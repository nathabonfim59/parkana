import { createDataFrame } from '@grafana/data';
import { defaults } from './queries';
import { context, relatedByID, similar, similarText } from './related';
import { contextProblem, identifiers, readRow, Row } from './rows';

jest.mock('@grafana/runtime', () => ({}));

const anchor: Row = {
  ms: 1797236031043,
  ns: '1797236031043123000',
  line: 'timeout',
  labels: { service_name: 'payments' },
  metadata: { trace_id: 'abc' },
  parsed: {},
  categorized: true,
};
const peer = { ...anchor, metadata: {}, line: '{"trace_id":"abc"}' };

test('the selected frame index carries exact ns, indexed labels and metadata, including extracted names', () => {
  const values: Record<string, unknown> = {
    Line: 'trace_id=logfmt',
    Time: anchor.ms,
    tsNs: anchor.ns,
    labels: { service_name: 'payments', trace_id_extracted: 'abc', trace_id: 'parsed' },
    labelTypes: { service_name: 'I', trace_id_extracted: 'S', trace_id: 'P' },
  };
  const frame = createDataFrame({ fields: Object.entries(values).map(([name, v]) => ({ name, values: [null, v] })) });
  const row = readRow(frame, 1);
  expect(row).toMatchObject({ ns: anchor.ns, labels: anchor.labels, categorized: true });
  expect(identifiers(row, 'trace_id')).toEqual([
    { key: 'trace_id', value: 'abc', source: 'metadata' },
    { key: 'trace_id', value: 'logfmt', source: 'line' },
    { key: 'trace_id', value: 'parsed', source: 'parsed' },
  ]);
  expect(contextProblem(readRow(frame, 0), '')).toContain('exact timestamps');
  for (const operation of ['drop', 'line_format', 'label_format']) {
    expect(contextProblem(row, '{} | ' + operation + ' field')).toContain('original line');
  }
});

test.each([anchor, peer])(
  'both storage directions use two bounded searches and verify the exact value and key',
  async (row) => {
    const read = jest
      .fn()
      .mockResolvedValueOnce([anchor])
      .mockResolvedValueOnce([anchor, peer, { ...peer, line: 'trace_id=abc123' }, { ...peer, line: 'message=abc' }]);
    const result = await relatedByID(read, defaults, identifiers(row, 'trace_id')[0], row.ms);
    const range = { from: row.ms - 300000, to: row.ms + 300000, direction: 'backward' };
    expect(read.mock.calls).toEqual([
      ['{service_name=~".+"} | trace_id="abc"', range, 200],
      ['{service_name=~".+"} |= "abc"', range, 200],
    ]);
    expect(result.rows).toEqual([anchor, peer]);
    expect(result.warnings).toEqual([]);
  }
);

test('invalid identifier uses text only, blanks, zeros and overlong UTF-8 are ignored', async () => {
  const row = { ...peer, line: 'trace.id="xyz 1"', metadata: { blank: ' ', zero: '000', long: '雪'.repeat(86) } };
  const ids = identifiers(row, 'blank,zero,long,trace.id');
  expect(ids).toEqual([{ key: 'trace.id', value: 'xyz 1', source: 'line' }]);
  const result = await relatedByID(async () => [row], defaults, ids[0], row.ms);
  expect(result.expressions).toEqual(['{service_name=~".+"} |= "xyz 1"']);
  expect(result.rows).toEqual([row]);
});

test('an exhausted search and a denied search keep their partial matches', async () => {
  const read = jest.fn().mockRejectedValueOnce({ status: 403 }).mockResolvedValueOnce(Array(200).fill(peer));
  const result = await relatedByID(read, defaults, identifiers(anchor, 'trace_id')[0], anchor.ms);
  expect(result.rows).toEqual([peer]);
  expect(result.warnings.join(' ')).toMatch(/Access denied.*capped/);
});

test('context skips supersets, keeps same-microsecond peers and compares nanoseconds without rounding', async () => {
  const supersets = Array.from({ length: 26 }, (_, i) => ({
    ...anchor,
    labels: { ...anchor.labels, extra: String(i) },
  }));
  const before = { ...peer, ns: String(BigInt(anchor.ns) - BigInt(1)) };
  const after = { ...peer, ns: String(BigInt(anchor.ns) + BigInt(1)) };
  const read = jest
    .fn()
    .mockResolvedValueOnce([...supersets, before, peer, anchor])
    .mockResolvedValueOnce([anchor, peer, after]);
  const result = await context(read, anchor);
  expect(read.mock.calls).toEqual([
    ['{service_name="payments"}', { from: anchor.ms - 300000, to: anchor.ms + 1, direction: 'backward' }, 100],
    ['{service_name="payments"}', { from: anchor.ms, to: anchor.ms + 300001, direction: 'forward' }, 100],
  ]);
  expect(result.rows).toEqual([before, peer, after]);
  const capped = await context(async () => Array(100).fill(supersets[0]), anchor);
  expect(capped.rows).toEqual([]);
  expect(capped.warnings.join(' ')).toMatch(/Before.*extra labels.*After/);
});

test('similarity is a one-hour literal search without numeric or UUID tokens', async () => {
  expect(similarText('a 1 00000000-1111-2222-3333-aaaaaaaaaaaa failed 25 deadbeef retry')).toEqual(['failed', 'retry']);
  const read = jest.fn().mockResolvedValue([]);
  await similar(read, { ...anchor, line: 'retry 2' }, defaults);
  expect(read).toHaveBeenCalledWith(
    '{service_name="payments"} |= "retry"',
    { from: anchor.ms - 1800000, to: anchor.ms + 1800000, direction: 'backward' },
    40
  );
});

test('remove one copy of the anchor after merging the padded millisecond', async () => {
  const result = await context(async () => [anchor, anchor, peer], anchor);
  expect(result.rows).toEqual([anchor, peer]);
});
