import { logql } from './logql';
import assert from 'node:assert/strict';
import * as RX from './engine';
import { displayValue } from './units';
const t = (n: string, l: string[], o: RX.Options, want?: string, ov?: RX.Choices) => {
  const r = RX.build(l, ov, o);
  assert(r, n);
  assert(r.ok.every(Boolean), n + ' must match its own lines');
  if (want) {
    assert.equal(r.re, want, n);
  }
  return r;
};
const C = (i: number, w = 'customer') => `[2026-12-14T13:3${i}:05Z] - Error while sending to ${w} ${1234 * (i + 1)}`,
  TS = '\\d{4}-\\d\\d-\\d\\d[T ]\\d\\d:\\d\\d:\\d\\d(?:[.,]\\d+)?(?:Z|[+-]\\d\\d:?\\d\\d)?';
test('examples, variants, optional tokens, escaping and comma lists', () => {
  let r = t('one line', [C(1)], {}, `\\[${TS}\\] - Error while sending to customer \\d+`);
  assert.deepEqual(r.fields, ['time', 'customer']);
  t('three lines', [C(1), C(2), C(3)], {}, `\\[${TS}\\] - Error while sending to customer \\d+`);
  t(
    'repeated word choice',
    [C(1), C(2), C(3, 'supplier')],
    {},
    `\\[${TS}\\] - Error while sending to (?:customer|supplier) \\d+`
  );
  t(
    'order does not matter',
    [C(3, 'supplier'), C(1), C(2)],
    {},
    `\\[${TS}\\] - Error while sending to (?:customer|supplier) \\d+`
  );
  r = t('start at Error', [C(1), C(2)], { start: 'LError#1' }, 'Error while sending to customer \\d+');
  assert.equal(r.lit, 'Error while sending to customer ');
  assert(!r.js.test('Error while sending to customer x'));
  t(
    'cut survives a new line',
    [C(1), C(2), C(3).replace('Error', 'Timeout')],
    { start: 'LError#1' },
    '(?:Timeout|Error) while sending to customer \\d+'
  );
  t('override', [C(1), C(2)], { start: 'LError#1' }, 'Error while sending to \\w+ \\d+', {
    'Lcustomer#1': { k: 'word' },
  });
  t(
    'units',
    ['card timeout after 5029ms order=81082', 'card timeout after 5011ms order=60053'],
    { whole: true },
    '^card timeout after \\d+(?:\\.\\d+)? ?(?:ms) order=\\d+$'
  );
  t('optional part', ['user 12 failed', 'user 12 failed (retry)'], {});
  t('special characters', ['cost $5.10 (a+b)* [x] ^ |', 'cost $7.25 (a+b)* [x] ^ |'], {});
  t('backtick and dollar', ['run `ls $HOME` 12', 'run `ls $HOME` 13'], {});
  t('free text', ['mailbox full for bob', 'smtp 421 try again later for ann'], {});
  t('unrelated', ['alpha', '17 beta:gamma'], {});
  t('unicode', ['Falha no envio à cliente João 12', 'Falha no envio à cliente Zé 99'], {});
  t('ids', ['trace=4f2a9c1b77e0d3aa done', 'trace=90bb12fe34cd56ab done'], {}, 'trace=[0-9a-fA-F]{8,} done');
  t('quote', ['say "hi" 1\\2', 'say "yo" 3\\4'], {});
  t('ip', ['from 203.0.113.7 port 80', 'from 203.0.113.99 port 443'], {}, 'from \\d{1,3}(?:\\.\\d{1,3}){3} port \\d+');
  t('line breaks', ['\nfoo', 'foo'], { whole: true });
  t('line break inside', ['a 1\nb', 'a x y\nb'], { whole: true });
  assert.equal(RX.build([]), null);
  assert.equal(RX.build(['']), null);
  assert.equal(logql(null), '');
  {
    const a = Array.from({ length: 35 }, (_, i) => 'a-' + i + ' b' + '!@#%&'[i % 5]).join(', '),
      b = Array.from({ length: 35 }, (_, i) => (i % 2 ? 'x y' : 'z-') + i * 7).join(', ');
    const r = t('comma list', [a, b], {});
    let w = 0;
    for (const p of [', '.repeat(100) + '\n', a.slice(0, -3) + ' ?', ', '.repeat(900)]) {
      const n = performance.now();
      r.js.test(p);
      w = Math.max(w, performance.now() - n);
    }
    assert(w < 100);
  }
});
test('cut at customer identifies 2468, never the year 2026, and checks equal-value positions', () => {
  let r: RX.Pattern;
  {
    const S = [C(1), C(2, 'supplier'), C(3, 'supplier')],
      k = RX.build(S)!.g.at(-1)!.key;
    r = t('only the number', S, { start: k }, 'sending to (?:customer|supplier) \\d+');
    assert.deepEqual(r.js.exec(S[0])!.slice(1), ['2468']);
    assert.equal(r.wrong.length, 0);
    assert(r.g.at(-3)!.keep);
    const M = ['a=12 b=12', 'a=13 b=13'];
    r = t('equal values', M, { start: RX.build(M)!.g.at(-1)!.key });
    assert.equal(r.wrong.length, 0);
    assert.equal(r.js.exec('a=9 b=17')!.at(-1), '17');
    const F = ['job a b: failed at 1', 'job c-d e f: failed at 2'],
      e = RX.build(F)!.g.find((x) => x.k === 'any')!.key;
    r = t('cut after free text', F, { end: e });
    assert.equal(r.wrong.length, 0);
  }
});
test('20,000 generated examples and cuts plus 3,000 capture checks', () => {
  const T0 = { n: 0, w: 0 };
  let s = 3;
  const R = (n: number) => (s = (s * 16807) % 2147483647) % n,
    W = [
      'a',
      'err',
      'err',
      '12',
      '99.5',
      '$x',
      '(',
      ')',
      '.',
      '*',
      ' ',
      ' ',
      ' ',
      '=',
      '\\',
      '`',
      '"',
      '[',
      '203.0.113.4',
      'é',
      '_',
      '-',
      '|',
      '+',
      '?',
      '{',
      '}',
      '^',
      'deadbeef0123',
      '\n',
      ':',
      '/',
    ];
  for (let i = 0; i < 20000; i++) {
    const l = Array.from({ length: 1 + R(5) }, () => Array.from({ length: 1 + R(14) }, () => W[R(W.length)]).join(''));
    const f = t('fuzz ' + JSON.stringify(l), l, { whole: !!R(2) });
    if (!f) {
      continue;
    }
    T0.n++;
    if (f.wrong.length) {
      T0.w++;
    }
    const K = f.g.map((x) => x.key),
      c = t('fuzz cut', l, { start: K[R(K.length)], end: R(2) ? K[R(K.length)] : undefined });
    T0.n++;
    if (c.wrong.length) {
      T0.w++;
    }
  }
  expect(T0.n).toBe(40000);
  // RE2 check input: one JSON [regex, named, lines] per row
  const out = [];
  for (let i = 0; i < 3000; i++) {
    const l = Array.from({ length: 1 + R(4) }, () => Array.from({ length: 1 + R(14) }, () => W[R(W.length)]).join(''));
    const k = RX.build(l),
      x = k && RX.build(l, {}, R(2) ? { whole: !!R(2) } : { start: k.g[R(k.g.length)].key });
    if (!x) {
      continue;
    }
    const E = l.filter(Boolean);
    out.push({
      want: x.wrong.length
        ? []
        : E.map((_, i) =>
            Object.fromEntries(
              x.g
                .filter((y) => x.fields.includes(y.name))
                .map((y) => [y.name, [l.filter(Boolean)[i].slice(0, y.at[i]), y.v[i]]])
            )
          ),
      re: x.re,
      named: x.named,
      q: '{a="b"}' + logql(x, true),
      lit: x.lit,
      lines: l.filter(Boolean),
    });
  }
  for (const { lines, named, want } of out) {
    const re = new RegExp(named.replaceAll('(?P<', '(?<'), 'd');
    lines.forEach((line, i) => {
      const m = re.exec(line);
      assert(m);
      for (const [name, [before, value]] of Object.entries(want[i] ?? {})) {
        if (!value) {
          continue;
        }
        assert.equal(m.groups![name], value);
        assert.equal(m.indices!.groups![name][0], before.length);
      }
    });
  }
}, 120000);
test('large samples', () => {
  const big = Array.from({ length: 20 }, (_, i) => ('word' + i + ' x=1 ').repeat(150).slice(0, 2000));
  expect(RX.build(big)?.ok.every(Boolean)).toBe(true);
  const J = (k: number) =>
    JSON.stringify(Object.fromEntries(Array.from({ length: 90 }, (_, i) => ['k' + i, k * i + '-v'])));
  expect(RX.build(Array.from({ length: 20 }, (_, k) => J(k)))?.ok.every(Boolean)).toBe(true);
});

test('preview uses RE2 whitespace for any text and non-space checks', () => {
  const pattern = RX.build(['id=a.b', 'id=c:d'])!;
  for (const space of ['\u00a0', '\u2003', '\v']) {
    expect(pattern.js.exec('id=a' + space + 'b')?.[1]).toBe('a' + space + 'b');
  }
  expect(RX.browserPattern('\\\\S')).toBe('\\\\S');
  expect(RX.browserPattern('[\\s\\S]')).toBe('[^]');
});
test('units after a space describe the number before them', () => {
  const p = RX.build(['in 5 ms', 'in 12 ms with coupon X1'])!;
  expect(p.fields[0]).toBe('duration_ms');
  expect(p.fields).not.toContain('ms');
});

test('a duration selection includes the unit and accepts the observed units with or without spaces', () => {
  const lines = [
    'payment failed in 412 ms customer=acme order=11044',
    'payment failed in 1.2 s customer=oak order=11043',
  ];
  const token = RX.tokens(lines[0]).find((t) => t.text === '412 ms')!;
  const p = t('durations', lines.slice(0, 1), { captures: [token], whole: true, observed: lines });
  expect(p.fields).toEqual(['duration_ms']);
  expect(p.wrong).toEqual([]);
  expect(p.js.exec(lines[1])?.groups?.duration_ms).toBe('1.2 s');
  expect(p.js.exec(lines[1].replace('1.2 s', '1.2s'))?.groups?.duration_ms).toBe('1.2s');
  expect(p.js.test(lines[1].replace('1.2 s', '1.2'))).toBe(false);
  expect(p.js.test(lines[1].replace('1.2 s', '1.2 h'))).toBe(false);
  expect(logql(p, true)).toContain('label_format duration_ms=');
  expect(displayValue('1.2 s', 'ms')).toBe('1200 ms');
  expect(displayValue('1.5MiB', 'KB')).toBe('1572.864 KB');
  for (const unit of ['ns', 'us', 'µs', 'ms', 's', 'm', 'h', 'KB', 'MiB']) {
    const result = RX.build(['t=12 ' + unit])!;
    expect(result.g.at(-1)?.unit).toBe(unit);
  }
  expect(RX.build(['n=412'])!.g.at(-1)?.unit).toBeUndefined();
  const seed = 'elapsed 1.2 s';
  const capture = RX.tokens(seed).at(-1)!;
  const observed = [seed, 'elapsed 50ms', 'elapsed 19 ms'];
  const measure = (name: string) => RX.build([seed], {}, { observed, captures: [{ ...capture, name }] })!.g.at(-1)!;
  expect(measure('elapsed').unit).toBe('ms');
  expect(measure('elapsed_ns').unit).toBe('ns');
  expect(measure('elapsed').raw).not.toContain('ns');
});
