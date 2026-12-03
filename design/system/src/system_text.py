"""Prose of the Parkana design system: the brand book (README.md), asset group notes, component guidelines."""

README = """Parkana is a log store: logs go in as lines, land as Parquet files on object storage, and come back through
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
"""

LOGOS_README = """# Logos

The Parkana mark (heavy square p) and wordmark, exported from `design/logo` in the repository. Inks are fixed per file because `<img>` cannot inherit colour:

| file | ink | ground |
|---|---|---|
| `parkana-mark-ink.svg` | ink #15131c (`text` light) | paper, chalk, lime |
| `parkana-mark-lime.svg` | lime #c5f04a (`mark` dark) | ink, night |
| `parkana-lockup-light.svg` | ink mark and word | paper |
| `parkana-lockup-dark.svg` | lime mark, paper word | ink |
| `parkana-wordmark-light.svg` / `-dark.svg` | the mark as the p of the word, ink / paper | paper / ink |
| `parkana-tile-brand.svg`, `parkana-tile-brand-512.png` | ink on a lime tile | any (app icon, avatar) |
| `parkana-tile-dark.svg` / `-light.svg` | lime on ink / ink on paper, with an edge | any |
| `favicon.svg` | the 32 px pixel-snapped master on lime | browser tabs |

Below 32 px use `favicon.svg`: it is redrawn on a 32 grid (stroke 4, gap 2) so the gaps stay open.
"""

ICONS_README = """# Icons

41 Parkana icons, 24 x 24, stroke 2, round caps and joins. Each `*.svg` here is drawn in ink #15131c (the `text` colour of the light theme) for use as `<img>`. For UI, inline the markup from `icons.json`, which uses `stroke="currentColor"`, so the icon takes the text colour (lime in a dark nav, moss for a light link).

Domain: parkana (the mark), logs, stream, live, search, query, ingest, download, store, file, catalog, compact, retention, pipeline, redact, table, tag, tenant, alert, dashboard, metrics, node, shield, settings, terminal, code, agent.
Interface: copy, check, close, plus, arrow-right, external, chevron, info, warning, error, link, filter, menu, calendar.

Source: `design/system/src/icons.py` in the repository. Add an icon there, on the same grid, and rebuild.
"""

BANNERS_README = """# Banners

Generated by `design/system/src/banners.py` from the mark and outlined fonts; inks are the palette's.

| file | size | use |
|---|---|---|
| `social-ledger.png` | 1280 x 640 | GitHub social preview, default link card |
| `social-slab.png` | 1280 x 640 | announcements, talks |
| `social-light.png`, `social-paper.png` | 1280 x 640 | light link cards |
| `readme-dark.svg`, `readme-light.svg` | 1280 x 320 | README header (`<picture>` with `prefers-color-scheme`) |
| `release.svg` | 1280 x 640 | release card, regenerate with the version |
| `hero-dark.svg`, `hero-light.svg` | 640 x 640 | docs home hero image |
"""

LOGO_README = """The Parkana mark and lockup: one line that folds into a p, in `mark` on dark and `text` on light, or `on-brand` on the lime tile.

Use the files in `assets/Logos/` (or inline the mark with `stroke: var(--mark)`); never retype the wordmark.

- Provide: nothing but a size. The lockup needs 96 px of width at least; below 32 px use `favicon.svg`.
- Clear space: the bowl's height on every side.
- Do: the lime tile (`brand`, corners `radius-tile`) for app icons and avatars.
- Don't: put the mark on any tile colour but `brand`, `bg` or `bg-raised`; recolour, outline, rotate or animate it.
"""

ICONS_COMP_README = """Parkana's 41 icons on a 24 px grid with a 2 px stroke, drawn by the mark's rules (round caps, tight corners, the fold, a short last line).

- Provide: the icon's markup from `assets/Icons/icons.json` inside an element with class `pk-ico` (20 px) or your own size; colour comes from `color`.
- Sizes 24, 20 and 16. Decorative icons get `aria-hidden="true"`; an icon-only button gets an `aria-label`.
- Don't mix in another icon set or emoji, and don't change the stroke width.
"""

PATTERN_README = """Log lines: rounded bars at a pitch of 1.5 bar heights (gap = half a bar), lengths varying, one line replaced by the mark in `mark`.

- Provide: a container and a bar height (`--pk-bar`, 12 px in UI, 22 to 40 px in artwork). Mark it `aria-hidden`.
- Bars are `line`, the mark or lead line is `mark`. One field per view, never behind text.
- Use for empty states, the docs hero, banners and section breaks on the landing page.
"""

BUTTON_README = """Buttons start an action: `pk-btn--primary` for the one main action in a view, `pk-btn--outline` for the rest, `pk-btn--ghost` for low-weight links that act.

- Provide: a `<button>` or `<a>` with `class="pk-btn pk-btn--primary"` (or outline, ghost), a sentence-case label and an optional 20 px icon before it (after it for "next" arrows).
- Heights: 40 px default, 32 px with `pk-btn--sm`. Radius `radius-md`.
- Primary is `action` with `on-action`: lime with ink text on dark, ink with lime text on light.
- One primary per view. Disabled buttons keep their label and say why nearby.
"""

BADGE_README = """Badges label a log level, a state or a version in mono caps: `debug`, `info`, `warn`, `error`, `ok`, `neutral`.

- Provide: a `<span class="pk-badge pk-badge--warn">` with the word, and the level's icon for info, warn, error and ok.
- The colour is the border and the text (`debug`, `info`, `warning`, `danger`, `success`, `text-muted`); the fill stays `bg`. The word is always there, so colour is never the only signal.
"""

LOGLINE_README = """One log entry per row: a level bar, the timestamp, the level, the line and (optionally) its labels; the core of every Parkana screen.

- Provide: rows inside `pk-logs`, each `pk-log pk-log--<level>` with `pk-log__bar`, `pk-log__ts` (UTC, milliseconds), `pk-log__lvl`, `pk-log__msg` and an optional `pk-log__labels` line.
- Matches of a line filter are wrapped in `<mark>` (lime fill, ink text).
- Everything is mono (`code` at 13 px). Long lines wrap; never truncate a log line without a way to expand it.
"""

CODE_README = """Code blocks for LogQL, SQL, shell and config, with a mono header naming the language and a copy button; `pk-icode` for flags and paths in running text.

- Provide: `<div class="pk-code">` with a `pk-code__head` (language, copy button) and a `<pre>`. Highlight classes: `k` keyword (`accent`), `s` string (`info`), `n` number or duration (`warning`), `c` comment (`text-muted`).
- Inline: `<code class="pk-icode">` for flags, env vars, paths and label names.
"""

CALLOUT_README = """Callouts set off a note the reader must not miss: `info` (including "Unreleased"), `warn` (data at risk), `danger` (data loss), `tip`.

- Provide: `pk-callout pk-callout--<kind>` with the kind's 20 px icon, a short `pk-callout__title` and one or two sentences in `pk-callout__body`.
- At most one per screen of text. Don't use a callout for ordinary emphasis.
"""

CARD_README = """Feature cards: an icon in a sunken square, a title, two lines of copy; three across on the landing page and in docs indexes.

- Provide: `pk-card` (an `<a>` when it links), `pk-card__icon` with a 24 px icon in `mark`, `pk-card__title` (h3) and `pk-card__body`.
- Facts, not adjectives: say what it does and the number.
"""

QUERY_README = """The LogQL query bar: search icon, a mono input, the time range and a run button.

- Provide: a `<label class="pk-query">` around the icon, the `<input>` (with an accessible name), `pk-query__range` and a small primary button.
- Border `line-strong`; the whole bar shows the focus ring when the input has focus.
"""

NAV_README = """The site header of the docs and landing page: the mark and the word, the section links, the version badge and the repository link.

- Provide: `pk-nav` with `pk-nav__brand` (inline mark + "parkana"), `pk-nav__link` items (`aria-current="page"` on the active one, underlined in `mark`), a spacer, the version `Badge` and an outline small `Button`.
- Height 56 px, hairline `line` below.
"""
