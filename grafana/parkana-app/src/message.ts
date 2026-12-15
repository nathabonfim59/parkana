const names = ['message', 'msg', 'log', 'error', 'err'];

// Indent validated JSON without rewriting numbers, escaped strings or duplicate keys.
export function detailLine(line: string) {
  if (line.length > 16384 || !/^\s*[[{]/.test(line)) {
    return line;
  }
  try {
    JSON.parse(line);
    let depth = 0;
    const newline = () => '\n' + '  '.repeat(depth);
    return line.replace(/"(?:\\.|[^"\\])*"|\{\s*\}|\[\s*\]|\s+|[{}[\],:]/g, (token) => {
      switch (token) {
        case '{':
        case '[':
          if (++depth > 64) {
            throw new Error('Too deeply nested to display');
          }
          return token + newline();
        case '}':
        case ']':
          depth--;
          return newline() + token;
        case ',':
          return ',' + newline();
        case ':':
          return ': ';
        default:
          return token.trim();
      }
    });
  } catch {
    return line;
  }
}

// Only prettify a complete record. This never replaces the line on the Row.
export function messageParts(line: string) {
  if (line.length > 16384) {
    return;
  }
  const text = line.trim();
  let record: Record<string, unknown>;
  try {
    if (text.startsWith('{')) {
      record = JSON.parse(text);
    } else {
      record = Object.create(null);
      const pair = /([^\s="]+)=("(?:[^"\\]|\\.)*"|[^"\s]*)(?:\s+|$)/y;
      while (pair.lastIndex < text.length) {
        const match = pair.exec(text);
        if (!match || Object.hasOwn(record, match[1])) {
          return;
        }
        record[match[1]] = match[2].startsWith('"') ? JSON.parse(match[2]) : match[2];
      }
    }
    const name = names.find((k) => typeof record[k] === 'string');
    if (!name) {
      return;
    }
    const extra = Object.entries(record)
      .filter(([k]) => k !== name)
      .map(([k, v]) => k + '=' + (typeof v === 'string' && !/\s/.test(v) ? v : JSON.stringify(v)))
      .join('  ');
    return { message: String(record[name]), extra };
  } catch {
    return;
  }
}

export function preference(key: string, fallback: string) {
  try {
    return localStorage.getItem('parkana-apm.' + key) ?? fallback;
  } catch {
    return fallback;
  }
}
export function remember(key: string, value: string) {
  try {
    localStorage.setItem('parkana-apm.' + key, value);
  } catch {
    /* Storage may be disabled. */
  }
}
