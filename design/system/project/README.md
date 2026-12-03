Parkana is a log store: logs go in as lines, land as Parquet files on object storage, and come back through
a Loki-compatible API. The identity says that and nothing else. One mark (a single line that folds back into a p), one
signal colour (lime) on ink or paper, one ornament (log lines). Build every page, banner and screen from the
tokens and assets here; do not draw new marks or pick new colours.

## Content fundamentals

Parkana's voice is the voice of its docs: plain words, whole sentences, active voice, facts and numbers.

- Write sentence case everywhere: headings, buttons, nav, banners. "Run with S3", not "Run With S3".
- Say what happens, with the number: "Flushed every 30 seconds or at 64 MiB", not "blazing fast flushes".
- Address the reader as "you"; the project is "Parkana", never "we" in product copy.
- No em dashes or en dashes. Use a colon, a comma, parentheses or two sentences.
- No marketing filler ("seamless", "powerful", "next-gen"), no emoji, no exclamation marks.
- Name the release honestly: the latest release is the one in `CHANGELOG.md`; anything under "Unreleased" is labelled unreleased (use the info `Callout`).
- Examples use documentation addresses (`203.0.113.0/24`, `example.com`) and placeholder secrets.
- Write the name "Parkana" in prose. The wordmark is lowercase `parkana`; do not type the lowercase form in running text.

- Name other projects only to state a fact about Parkana: "a Loki-compatible HTTP API", "Grafana's built-in Loki datasource". Never put another project's name in a headline, a tagline, a banner or the logo. Loki and Grafana are trademarks of Grafana Labs; Parkana is not affiliated with Grafana Labs.

Real copy to imitate: "Logs as Parquet, on any object store." "A log store with a Loki-compatible HTTP API." "Grafana reads Parkana through its built-in Loki datasource, so Explore, dashboards, live tail and alerts work unchanged."

## Logo

The mark is one line: it drops as the stem of a p, turns, runs right, folds back and stops short inside its own bowl, like a log line still being written. The heavy square version is the only mark. Assets live in `assets/Logos/` (see its README); the `Logo` component shows them live.

- On `bg` dark: the mark in `mark` (lime), the word in `text` (paper). On `bg` light: mark and word in `text` (ink).
- The brand tile is `brand` (lime) with the mark in `on-brand` (ink), corners `radius-tile`. Use it for avatars, the app icon and the favicon.
- Clear space around the lockup: the height of the bowl on every side. Minimum size: mark 16 px (use `favicon.svg` or the 32 px master below 32 px), lockup 96 px wide.
- Never: recolour the mark in any hue but `mark`, `text` or `on-brand`; put lime on paper (1.21:1); outline it, add effects, rotate it, set it in a circle or a rounded square of another colour (a P on a rounded square reads as a parking sign); retype the wordmark in a font.

## Colour

Two themes, dark first. Lime is the signal: it marks what matters (the mark, the primary action, the focus ring, a match) and nothing decorative.

| token | dark | light | use |
|---|---|---|---|
| `bg` | ink #15131c | paper #f6f5ef | page |
| `bg-raised` | night #24212e | #fdfcf8 | cards, code, menus |
| `bg-sunken` | #0f0d15 | chalk #e6e4da | log list, inline code |
| `text` / `text-muted` | paper / fog | ink / slate | copy |
| `accent` | lime | moss #3f5f0a | links, active nav |
| `action` / `on-action` | lime / ink | ink / lime | primary button |
| `brand` / `on-brand` | lime / ink | lime / ink | tile, highlight |

- Body copy is `text` on `bg`, `bg-raised` or `bg-sunken`; secondary copy is `text-muted` on the same grounds. Every such pair is at least 4.5:1 in both themes (lowest: `text-muted` on `bg-sunken` light, 5.34:1).
- Links are `accent`. In light, `accent` is moss, never lime.
- Status colours (`success`, `info`, `warning`, `danger`, `debug`) are text and icon colours, not fills. Every status also carries its icon or its word: success (lime or moss) and danger are not told apart by hue alone.
- The `palette-*` tokens are the raw brand colours for artwork (banners, the cover). Use the semantic tokens in UI.

## Type

Outfit (geometric sans, variable 100 to 900) for everything you read; Red Hat Mono (variable 300 to 700) for what a machine reads: code, LogQL, log lines, timestamps, versions, flags and the `eyebrow`. Both are OFL and ship as files in `fonts/`.

- Headings `display`, `h1`, `h2`, `h3` in Outfit 600 with slight negative tracking. Body `body`, `lead`, `body-sm`; UI labels `label` (500).
- Mono styles: `code` for blocks and log lines, `meta` for timestamps and badges, `eyebrow` (uppercase, +0.08em) above headings.
- Numbers that line up (timestamps, byte counts) go in mono.
- The wordmark is outlined Outfit 500 with the mark as its p; do not set "parkana" in Outfit to imitate it.

## Spacing, radius, borders

- A 4 px pitch: `space-1` to `space-16`. Card padding `space-6`, gaps between cards `space-4`, sections `space-8` to `space-12`.
- Tight corners, like the mark: `radius-sm` for badges and inline code, `radius-md` for buttons, inputs and code blocks, `radius-lg` for cards and menus, `radius-full` only for the log-line bars.
- Borders, not shadows: hairlines in `line` separate; control borders are `line-strong` (3:1). `shadow-pop` only for things that float (menus, popovers).
- Focus: a 2 px solid ring in `focus` with a 2 px offset (`stroke-focus`). It is at least 3:1 on every surface in both themes.

## Iconography

Parkana's own set: 41 icons on a 24 px grid with a 2 px stroke (`stroke-icon`), round caps and joins, corner radius 2, built by the same rules as the mark. A U-turn is a half circle (the fold), and in an icon made of lines the last line is short. The set includes the mark itself as `parkana`. See `assets/Icons/` and the `Icons` component.

- Inline the SVG from `assets/Icons/icons.json` (stroke `currentColor`) so icons take the text colour. The files in `assets/Icons/*.svg` are drawn in ink for `<img>` and previews.
- Sizes: 24 (cards, nav), 20 (buttons, callouts), 16 (dense tables, badges at 14). Never mix in another icon set, and never use emoji as icons.
- An icon next to a label is decoration (`aria-hidden`); an icon alone (a copy button) needs an accessible name.

## Pattern

Log lines: rounded bars (`radius-full`) at a pitch of 1.5 bar heights (the gap is half the bar, as in the mark), lengths varying, the last line of a block short. In brand artwork one line is replaced by the mark, drawn with the same stroke as the bars, so the mark becomes one of the lines. Bars are `line` on `bg`; the mark is `mark`. See the `Pattern` component and the banners.

- Use it on banners, the docs hero, empty states and the cover. Not behind text, and not more than one field per view.

## Banners

All banners are in `assets/Banners/` as SVG (outlined text, no fonts needed) with PNG exports for social previews. Text column on the left (lockup, then one mono tagline line), the log-line field on the right, never touching (64 px clear).

- `social-ledger.png` (1280 x 640) is the GitHub social preview and the default link card; `social-slab.png` is the loud alternative for announcements; `social-light.png` and `social-paper.png` are light versions.
- `readme-dark.svg` and `readme-light.svg` (1280 x 320) head the README, swapped by `prefers-color-scheme`.
- `release.svg` is the release card: the version in Outfit 600 at 168 px. Regenerate it per release with `design/system/src/banners.py`.
- `hero-dark.svg` and `hero-light.svg` (640 x 640) are the docs home hero image.

## Components

The components here are what the docs site and the Grafana plugin need: `Button`, `Badge`, `LogLine`, `CodeBlock`, `Callout`, `FeatureCard`, `QueryBar`, `NavBar`, plus the brand cards `Logo`, `Icons` and `Pattern`. They are plain HTML with classes from `components/bundle.css` (prefix `pk-`), every value a token. Put `class="pk"` on the root to get the fonts, colours and focus ring.
