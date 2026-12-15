import { commonUnit, unitType, unitOf } from './units';

// Alignment and capture verification are run only inside a disposable worker.
export type Choices = Record<string, { k?: string; name?: string }>;
export interface Capture {
  start: number;
  end: number;
  k?: string;
  name?: string;
}
export interface Options {
  captures?: Capture[];
  observed?: string[];
  reserved?: string[];
  whole?: boolean;
  start?: string;
  end?: string;
}
export interface Part {
  s?: string;
  unit?: string;
  v: string[];
  key: string;
  space: boolean;
  opt: boolean;
  u: string[];
  fits: Array<(typeof T)[number]>;
  alt: string;
  auto: string;
  k: string;
  type: string;
  raw: string;
  num: boolean;
  name: string;
  at: number[];
  on: boolean;
  keep: boolean;
}
export type Pattern = NonNullable<ReturnType<typeof build>>;
const TOK =
  /\d{4}-\d\d-\d\d[T ]\d\d:\d\d:\d\d(?:[.,]\d+)?(?:Z|[+-]\d\d:?\d\d)?|[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}|\d{1,3}(?:\.\d{1,3}){3}(?![\d.])|\d\d:\d\d:\d\d(?:[.,]\d+)?|\d+(?:\.\d+)? ?(?:ns|us|µs|ms|s|m|h|[KMGT]i?B|B)(?![\p{L}\d_])|(?=[0-9a-z]*\d)(?=[0-9a-z]*[a-z])[0-9a-z]{9,}|\d+(?:\.\d+)?|[\p{L}_]+|[\t\n\f\r ]+|[^]/gu;
// Only translate unescaped instructions. A literal backslash followed by
// the letter S must remain literal when comparing the selected spans.
export function browserPattern(source: string) {
  return source.replace(/\\\\|\[\\s\\S\]|\\S/g, (token) =>
    token === '\\\\' ? token : token === '\\S' ? '[^\\t\\n\\f\\r ]' : '[^]'
  );
}
const T = [
  ['time', 'Timestamp', '\\d{4}-\\d\\d-\\d\\d[T ]\\d\\d:\\d\\d:\\d\\d(?:[.,]\\d+)?(?:Z|[+-]\\d\\d:?\\d\\d)?'],
  ['clock', 'Clock time', '\\d\\d:\\d\\d:\\d\\d(?:[.,]\\d+)?'],
  ['uuid', 'UUID', '[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}'],
  ['ip', 'IP address', '\\d{1,3}(?:\\.\\d{1,3}){3}'],
  ['duration', 'Duration', '\\d+(?:\\.\\d+)? ?(?:ns|us|µs|ms|s|m|h)'],
  ['bytes', 'Bytes', '\\d+(?:\\.\\d+)? ?(?:[KMGT]i?B|B)'],
  ['int', 'Number', '\\d+'],
  ['dec', 'Decimal number', '\\d+(?:\\.\\d+)?'],
  ['hex', 'Hex ID', '[0-9a-fA-F]{8,}'],
  ['word', 'Word', '\\w+'],
  ['nosp', 'Anything without spaces', '\\S+'],
  ['any', 'Any text', '[\\s\\S]+?'],
].map(([k, n, re]) => ({ k, n, re, t: new RegExp('^(?:' + browserPattern(re) + ')$') }));
const VOL = ['time', 'clock', 'uuid', 'ip', 'int', 'dec', 'duration', 'bytes'];
// "$" becomes \x24 because Grafana expands $name even inside strings.
const esc = (s: string) => s.replace(/[\\^.|?*+()[\]{}]/g, '\\$&').replace(/\$/g, '\\x24');
// At most 300 tokens; the rest of a long line is one token, so alignment stays small.
const MAX = 300,
  tok = (s: string): string[] => {
    const t = s.match(TOK) || [];
    return t.length > MAX ? [...t.slice(0, MAX - 1), t.slice(MAX - 1).join('')] : t;
  },
  ws = (s: string) => /^[\t\n\f\r ]+$/.test(s),
  wt = (s: string) => (ws(s) ? 1 : /[\p{L}\d]/u.test(s) ? 6 : 2);
const fit = (ss: string[]) => T.filter((t) => ss.every((s) => t.t.test(s)));
const isId = (s: string) => s.length > 8 && /\d/.test(s) && /[a-z]/i.test(s);
// Heaviest common subsequence of two token lists, as index pairs.
const lcs = (a: string[], b: string[]) => {
  const n = b.length + 1,
    d = new Uint32Array((a.length + 1) * n);
  for (let i = a.length - 1; i >= 0; i--) {
    for (let j = b.length - 1; j >= 0; j--) {
      d[i * n + j] = Math.max(
        d[(i + 1) * n + j],
        d[i * n + j + 1],
        a[i] === b[j] ? d[(i + 1) * n + j + 1] + wt(a[i]) : 0
      );
    }
  }
  const o = [];
  let i = 0,
    j = 0;
  while (i < a.length && j < b.length) {
    if (a[i] === b[j] && d[i * n + j] === d[(i + 1) * n + j + 1] + wt(a[i])) {
      o.push([i, j]);
      i++;
      j++;
    } else if (d[(i + 1) * n + j] >= d[i * n + j + 1]) {
      i++;
    } else {
      j++;
    }
  }
  return o;
};
// Parts shared by every line stay literal; what lies between them is a variable with one sample per line.
export function tokens(line: string) {
  if (!line || line.length > 2000) {
    return [];
  }
  let start = 0;
  return tok(line).map((text) => {
    const token = { text, start, end: start + text.length };
    start = token.end;
    return token;
  });
}

const align = (lines: string[], captures?: Capture[]) => {
  const L = lines.map(tok);
  // Keep an explicitly selected span intact, even if it crosses token boundaries.
  if (captures?.length) {
    const seed = lines[0];
    let at = 0;
    const parts: string[] = [];
    for (const c of [...captures].sort((a, b) => a.start - b.start)) {
      if (c.start < at || c.end <= c.start || c.end > seed.length) {
        throw new Error('Overlapping or invalid fields.');
      }
      parts.push(...tok(seed.slice(at, c.start)), seed.slice(c.start, c.end));
      at = c.end;
    }
    parts.push(...tok(seed.slice(at)));
    if (parts.length > MAX) {
      throw new Error('Too many parts.');
    }
    L[0] = parts;
  }
  let c = L[0].map((s, i) => ({ s, at: [i] }));
  for (const x of L.slice(1)) {
    c = lcs(
      c.map((y) => y.s),
      x
    ).map(([i, j]) => ({ s: c[i].s, at: [...c[i].at, j] }));
  }
  const gap = (p: (typeof c)[number], q: (typeof c)[number]) =>
    L.map((l, k) => l.slice(p ? p.at[k] + 1 : 0, q ? q.at[k] : l.length).join(''));
  for (let i = 0; i < c.length; i++) {
    if (ws(c[i].s)) {
      const a = gap(c[i - 1], c[i]),
        b = gap(c[i], c[i + 1]);
      if (a.some(Boolean) && b.some(Boolean) && [...a, ...b].some((s) => /[\t\n\f\r ]/.test(s))) {
        c.splice(i, 1);
        i = Math.max(-1, i - 2);
      }
    }
  }
  // Two loose gaps with no whitespace between them overlap, which is unreadable and slow to backtrack: make them one.
  const loose = (v: string[]) => {
    const u = v.filter(Boolean);
    return u.length > 0 && /^(nosp|any)$/.test(fit(u)[0].k);
  };
  for (let i = 0; i < c.length; i++) {
    if (loose(gap(c[i - 1], c[i]))) {
      let j = i;
      while (j < c.length && !ws(c[j].s) && !gap(c[j], c[j + 1]).some(Boolean)) {
        j++;
      }
      if (j < c.length && !ws(c[j].s) && loose(gap(c[j], c[j + 1]))) {
        c.splice(i, j - i + 1);
        i--;
      }
    }
  }
  // Each "any text" multiplies backtracking, so keep two at most: merge the pair with the least fixed text between them.
  for (;;) {
    const A = [];
    for (let i = 0; i <= c.length; i++) {
      const u = gap(c[i - 1], c[i]).filter(Boolean);
      if (u.length && fit(u)[0].k === 'any') {
        A.push(i);
      }
    }
    if (A.length < 3) {
      break;
    }
    let m = 0,
      w = 1 / 0;
    for (let j = 1; j < A.length; j++) {
      let n = 0;
      for (let i = A[j - 1]; i < A[j]; i++) {
        n += wt(c[i].s);
      }
      if (n < w) {
        w = n;
        m = j;
      }
    }
    c.splice(A[m - 1], A[m] - A[m - 1]);
  }
  const g = [];
  for (let i = 0; i <= c.length; i++) {
    const v = gap(c[i - 1], c[i]);
    if (v.some(Boolean)) {
      // A measured value may be followed by an optional suffix, e.g. " with coupon".
      // Do not absorb that suffix into the quantity when the common tail is empty.
      const first = v.map((text) => tok(text)[0] ?? '');
      const kind = unitType(unitOf(first[0]));
      if (kind && v.some((text, j) => text !== first[j]) && first.every((text) => unitType(unitOf(text)) === kind)) {
        g.push({ v: first }, { v: v.map((text, j) => text.slice(first[j].length)) });
      } else {
        g.push({ v });
      }
    }
    if (c[i]) {
      g.push({ s: c[i].s, v: L.map(() => c[i].s) });
    }
  }
  return g as Part[];
};
const STOP = new Set('to after for in at is the of with and by from a an on was'.split(' '));
const name = (g: Part[], i: number, k: string) => {
  const nx = g[i + 1]?.space ? g[i + 2]?.s : g[i + 1]?.s;
  if (/^(ms|s|kb|mb)$/i.test(nx || '')) {
    return k === 'int' || k === 'dec' ? (/s$/i.test(nx!) ? 'duration_' : 'size_') + nx!.toLowerCase() : 'value';
  }
  if (k === 'time' || k === 'clock') {
    return 'time';
  }
  let j = i - 1;
  while (j >= 0 && g[j].s !== undefined && /^[\t\n\f\r =:"'#([-]+$/.test(g[j].s!)) {
    j--;
  }
  const unitOfPrevious = /^(ms|s|mb|kb)$/i.test(g[j]?.s ?? '') && g[g[j - 1]?.space ? j - 2 : j - 1]?.num;
  const w = !unitOfPrevious && j >= 0 && j < i ? g[j].s : '';
  return w && /^[A-Za-z_]\w*$/.test(w) && !STOP.has(w.toLowerCase())
    ? w.toLowerCase()
    : k === 'ip'
      ? 'ip'
      : k === 'uuid' || k === 'hex'
        ? 'id'
        : k === 'int' || k === 'dec'
          ? 'number'
          : 'value';
};
// ov: {key:{k,name}} holds the user's choices; keys follow the text, so they survive adding a line.
export const build = (lines: string[], ov: Choices = {}, o: Options = {}) => {
  lines = lines.filter(Boolean);
  if (!lines.length) {
    return null;
  }
  const seen: Record<string, number> = {},
    used = new Set([...(o.reserved ?? []), '__error__', '__error_details__', '__name__']);
  let last = '^';
  const g = align(lines, o.captures);
  const observed = (o.observed ?? [])
    .filter((line) => line.length <= 2000)
    .flatMap(tok)
    .map(unitOf)
    .filter((u) => unitType(u));
  const pos = lines.map(() => 0);
  const chosen = new Map<Part, Capture>();
  for (const x of g) {
    x.at = [...pos];
    const capture = o.captures?.find((c) => x.at[0] === c.start && x.at[0] + x.v[0].length === c.end);
    if (capture) {
      chosen.set(x, capture);
    }
    x.v.forEach((v, k) => (pos[k] += v.length));
  }
  const problems: string[] = [];
  if (o.captures && chosen.size !== o.captures.length) {
    problems.push('A field moved when the examples changed. Pick it again.');
  }
  g.forEach((x, i) => {
    const base = x.s !== undefined ? 'L' + x.s : 'V' + last;
    x.key = base + '#' + (seen[base] = (seen[base] || 0) + 1);
    if (x.s !== undefined) {
      last = x.key;
    }
    x.space = x.s !== undefined && ws(x.s);
    const full = x.v.filter(Boolean);
    x.opt = full.length < x.v.length;
    x.u = [...new Set(full)];
    x.fits = fit(x.u);
    x.alt = x.u
      .map(esc)
      .sort((a, b) => b.length - a.length || (a < b ? -1 : 1))
      .join('|');
    const f = x.fits[0],
      few = x.u.length < full.length && x.u.length < 5 && f && (f.k === 'word' || f.k === 'nosp');
    const ids = x.u.every(isId);
    x.auto =
      x.s === undefined
        ? few
          ? 'oneof'
          : ids && f?.k === 'word'
            ? 'word'
            : f?.k || 'any'
        : lines.length === 1 && !x.space && (VOL.includes(f?.k) || isId(x.s))
          ? f.k
          : 'exact';
    const picked = chosen.get(x);
    if (o.captures && x.auto === 'exact' && (picked || g[i - 1]?.s === '=')) {
      x.auto = f?.k ?? 'any';
    }
    const want = picked?.k ?? ov[x.key]?.k;
    x.k =
      want && ((want === 'exact' && x.s !== undefined) || want === 'oneof' || x.fits.some((t) => t.k === want))
        ? want
        : x.auto;
    if (picked && want && want !== x.k) {
      problems.push('The selected type does not fit all examples.');
    }
    x.type = x.k === 'exact' ? 'Exact text' : x.k === 'oneof' ? 'One of' : T.find((t) => t.k === x.k)!.n;
    x.raw = x.k === 'exact' ? esc(x.s!) : x.k === 'oneof' ? x.alt : T.find((t) => t.k === x.k)!.re;
  });
  // A cut follows its text: when a new line turns that text into a variable, cut at the variable.
  const at = (k: string) => {
    const i = g.findIndex((x) => x.key === k);
    if (i >= 0 || k[0] !== 'L') {
      return i;
    }
    const w = k.slice(1, k.lastIndexOf('#'));
    return g.findIndex((x) => x.s === undefined && x.v.includes(w));
  };
  let a = o.start ? at(o.start) : 0,
    b = o.end ? at(o.end) : g.length - 1;
  if (a < 0) {
    a = 0;
  }
  if (b < a) {
    b = g.length - 1;
  }
  g.forEach((x, i) => {
    const measured = x.k === 'duration' || x.k === 'bytes';
    x.num = x.k === 'int' || x.k === 'dec' || measured;
    if (x.k === 'exact') {
      return;
    }
    const picked = chosen.get(x);
    if (o.captures && !picked) {
      x.keep = true;
    }
    let suggested = name(g, i, x.k);
    if (measured) {
      const seen = observed.filter((u) => unitType(u) === x.k);
      const units = [...seen, ...x.u.map(unitOf)];
      const unit = commonUnit(seen.length ? seen : x.v.filter(Boolean).map(unitOf))!;
      const suffix = (picked?.name ?? ov[x.key]?.name)?.split('_').at(-1) ?? '';
      x.unit = unitType(suffix) === x.k ? suffix : unit;
      suggested = (x.k === 'duration' ? 'duration_' : 'size_') + (unit === 'µs' ? 'us' : unit);
      x.raw = '\\d+(?:\\.\\d+)? ?(?:' + [...new Set(units)].sort((a, b) => b.length - a.length).join('|') + ')';
    }
    if (o.captures && !picked) {
      return;
    }
    if (picked?.name !== undefined) {
      if (!/^[a-zA-Z_]\w*$/.test(picked.name) || picked.name.startsWith('__')) {
        problems.push('Use letters, digits and underscores. Start with a letter or a single underscore.');
      } else if (used.has(picked.name)) {
        problems.push(picked.name + ' is already a label, metadata key or field.');
      }
    }
    const n = (picked?.name || ov[x.key]?.name || suggested).replace(/\W/g, '_').replace(/^(\d)/, '_$1');
    let m = n,
      c = 2;
    while (used.has(m)) {
      m = n + '_' + c++;
    }
    used.add(m);
    x.name = m;
  });
  // Compare positions, not values: two equal numbers in a line would hide a wrong pick.
  const A = a,
    B = b,
    make = (a: number, b: number, pre = '', post = '') => {
      let re = '',
        named = '',
        run = '',
        lit = '';
      const fields: Part[] = [];
      const cut = () => {
        if (run.length > lit.length) {
          lit = run;
        }
        run = '';
      };
      for (let i = a; i <= b; i++) {
        const x = g[i];
        if (x.k === 'exact') {
          re += x.raw;
          named += x.raw;
          run += x.s;
          continue;
        }
        cut();
        const r = x.k === 'any' && i === b ? '[\\s\\S]+' : x.raw,
          q = x.opt ? '?' : '';
        re += x.k === 'oneof' || q ? `(?:${r})${q}` : r; // Context kept around the cut is matched but not captured.
        if (i < A || i > B || (o.captures && !chosen.has(x))) {
          named += x.k === 'oneof' || q ? `(?:${r})${q}` : r;
          continue;
        }
        named += `(?P<${x.name}>${r})${q}`;
        fields.push(x);
      }
      cut();
      re = pre + re + post;
      named = pre + named + post;
      const src = browserPattern(named.replace(/\(\?P</g, '(?<')),
        js = new RegExp(src),
        jd = new RegExp(src, 'd'),
        hit = lines.map((l) => jd.exec(l));
      return {
        a,
        b,
        re,
        named,
        lit,
        fields: fields.map((x) => x.name),
        js,
        ok: hit.map(Boolean),
        wrong: fields
          .filter((x) =>
            hit.some((m, k) => {
              if (!m) {
                return true;
              }
              const p = m.indices!.groups![x.name];
              return p ? p[0] !== x.at[k] || p[1] !== x.at[k] + x.v[k].length : x.v[k] !== '';
            })
          )
          .map((x) => x.name),
      };
    };
  const N = g.length - 1,
    full = a === 0 && b === N,
    word = (r: ReturnType<typeof make>) =>
      g.slice(r.a, r.b + 1).some((x) => x.k === 'exact' && /\p{L}{3,}/u.test(x.s!));
  let r = o.whole && full ? make(0, N, '^', '$') : make(a, b);
  // A cut can leave a pattern that finds another value first, such as the year in a timestamp.
  // Keep the nearest text around the cut until every field captures the value that was picked.
  if (!full && (r.wrong.length || !word(r))) {
    let best = r.wrong.length ? null : r,
      done = false;
    for (let y = b; y <= N && y <= b + 24 && !done; y++) {
      if (y > b && g[y].space) {
        continue;
      }
      for (let x = a; x >= 0 && x >= a - 24; x--) {
        if (x < a && g[x].space) {
          continue;
        }
        const c = make(x, y);
        if (c.wrong.length) {
          continue;
        }
        best = best || c;
        if (word(c)) {
          best = c;
          done = true;
          break;
        }
      }
      if (best) {
        break;
      }
    }
    r = best || make(0, N);
  }
  if (r.wrong.length && !(o.whole && full)) {
    const c = [make(r.a, r.b, r.a ? '' : '^', ''), make(r.a, r.b, '', r.b < N ? '' : '$'), make(0, N, '^', '$')].find(
      (c) => !c.wrong.length
    );
    if (c) {
      r = c;
    }
  }
  g.forEach((x, i) => {
    x.on = i >= r.a && i <= r.b;
    x.keep = x.on && (i < A || i > B);
  });
  return { g, ...r, problems };
};
// Share of a line's words that another line also has, 0 to 1.
const words = (s: string) => new Set(tok(s).filter((x) => /^\p{L}{2,}/u.test(x)));
export const near = (a: string, b: string) => {
  const x = words(a),
    y = words(b);
  let n = 0;
  for (const w of x) {
    if (y.has(w)) {
      n++;
    }
  }
  return n / Math.max(1, x.size, y.size);
};
