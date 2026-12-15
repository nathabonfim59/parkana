import { build, Choices, Options, Pattern, near } from './engine';
export interface Draft {
  lines: string[];
  choices: Choices;
  options: Options;
}
export interface Preview {
  values: Array<Record<string, string> | undefined>;
  matches: Array<{ index: number; spans: number[][] }>;
  misses: number[];
  similar: number[];
  wrong: string[];
}
export interface Input extends Draft {
  pool: string[];
  pattern?: Pattern;
}
export function preview({ lines, choices, options, pool, pattern }: Input): Preview {
  const values: Preview['values'] = [];
  const matches: Preview['matches'] = [];
  const misses: number[] = [];
  const similar: Array<[number, number]> = [];
  const wrong = new Set(pattern?.wrong);
  if (pattern) {
    const re = new RegExp(pattern.js.source, 'd');
    for (const [index, text] of pool.entries()) {
      if (text.length > 2000) {
        continue;
      }
      const score = lines.includes(text) ? 0 : near(lines[0], text);
      if (score >= 0.5) {
        similar.push([index, score]);
      }
      const m = re.exec(text);
      if (!m) {
        if (score >= 0.5) {
          misses.push(index);
        }
        continue;
      }
      const spans = Object.values(m.indices?.groups ?? {}).filter(Boolean);
      matches.push({ index, spans });
      values[index] = m.groups ?? {};
      // Re-align the sample with a preview line independently. Compare the
      // captured span, including when the same number occurs twice.
      if (matches.length <= 6 && !lines.includes(text) && pattern.fields.length) {
        const aligned = build([...lines.slice(0, 19), text], choices, { ...options, observed: [] });
        for (const part of pattern.g) {
          if (!pattern.fields.includes(part.name)) {
            continue;
          }
          const corresponding = aligned?.g.find((x) => x.key === part.key || x.name === part.name);
          const span = m.indices?.groups?.[part.name];
          if (
            corresponding &&
            span &&
            (span[0] !== corresponding.at.at(-1) || span[1] !== span[0] + corresponding.v.at(-1)!.length)
          ) {
            wrong.add(part.name);
          }
        }
      }
    }
  }
  return {
    values,
    matches,
    misses: misses.slice(0, 5),
    similar: similar
      .sort((a, b) => b[1] - a[1])
      .slice(0, 2)
      .map((x) => x[0]),
    wrong: [...wrong],
  };
}
