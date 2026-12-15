import type { Pattern } from './engine';
// LogQL string. Backticks keep regexes readable; a backtick or an inner "$" needs double quotes.
const str = (s: string) =>
  !/`|\$(?!$)|[\r\n]/.test(s)
    ? '`' + s + '`'
    : '"' +
      s
        .replace(/\\/g, '\\\\')
        .replace(/"/g, '\\"')
        .replace(/\n/g, '\\n')
        .replace(/\r/g, '\\r')
        .replace(/\$(?!$)/g, '\\x24') +
      '"';
function normalize(r: Pattern) {
  const parts = r.g.filter((x) => x.unit && r.fields.includes(x.name));
  return parts.length
    ? ' | label_format ' + parts.map((x) => x.name + '=' + str('{{ replace " " "" .' + x.name + ' }}')).join(', ')
    : '';
}
export const logql = (r: Pattern | null, cap = false) =>
  !r || !r.re
    ? ''
    : (new TextEncoder().encode(r.lit).length > 3 ? ` |= ${str(r.lit)}` : '') +
      ` |~ ${str(r.re)}` +
      (cap && r.fields.length ? ` | regexp ${str(r.named)}` + normalize(r) : '');
