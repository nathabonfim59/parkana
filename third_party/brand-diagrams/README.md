# brand-diagrams

Mermaid flowcharts drawn as accessible, on-brand SVG at build time. A markdown-it plugin (and so a
VitePress plugin) with swappable themes: no browser at build time, no script on the page, and the
same source and theme always give the same bytes.

**Playground:** https://nathabonfim59.github.io/brand-diagrams/ (swap the palette and the
elements, edit a diagram, copy the theme code).

```mermaid
flowchart LR
  accTitle: Release pipeline
  accDescr: A tag runs the tests and the build; publishing uploads the signed artifacts.
  %% icon tag=tag test=check build=terminal pub=download
  tag["tag<br>v1.4.0"]:::ext
  test["tests<br>unit, race"]
  build["build<br>5 targets"]
  pub["publish"]:::subject
  tag --> test --> build ==> pub
```

On GitHub the block above renders with Mermaid's own look; on a site that uses brand-diagrams it
renders in the theme: tiles with icons, one accent subject, outlines for what is outside the
system, stores with stacked lines, thick round-capped edges.

## How it works

1. beautiful-mermaid parses the flowchart.
2. Every label is measured with the theme's real font advance widths, so boxes fit their text.
3. ELK lays the graph out. If the layout is wider than the column (688 px by default), a plain
   chain becomes a snake of rows and any other graph tries the other direction.
4. The renderer draws every shape from the theme. Colors are CSS custom properties on the SVG,
   light by default and dark under `.dark`, so one inline SVG follows a site's theme switch.

It runs the same in Node and in a browser (the playground uses it live).

## Install

From a tag on GitHub (no npm release yet):

```sh
npm i -D github:nathabonfim59/brand-diagrams#v0.2.0
```

Node 20 or newer. Dependencies: `beautiful-mermaid` (parser) and `elkjs` (layout).

## Use it

### VitePress

```ts
// .vitepress/config.mts
import { defineConfig } from 'vitepress'
import { brandDiagrams } from 'brand-diagrams/markdown-it'
import { createTheme, themeCss } from 'brand-diagrams'

const theme = createTheme({ palette: 'tide' })

export default defineConfig({
  // The theme's stylesheet, once per page; the SVGs carry none (see below).
  head: [['style', {}, themeCss(theme)]],
  markdown: { config: (md) => md.use(brandDiagrams, { theme, styles: 'external' }) },
})
```

Use `styles: 'external'` in VitePress. VitePress compiles each page as a Vue template, and Vue
drops `<style>` elements from templates: an SVG that carries its own stylesheet looks right on a
fresh load (the server-rendered HTML keeps it) but renders unstyled, all black, after client-side
navigation. With `'external'` the SVGs carry only a theme class and the head holds the CSS.

Load the theme's fonts on the site (the default theme uses Outfit and Red Hat Mono, in `fonts/`
under the OFL) and give the figure some room:

```css
.bd-figure { margin: 24px auto; max-width: 688px; }
.bd-figure svg { display: block; max-width: 100%; height: auto; margin: 0 auto; }
.bd-figure figcaption { margin-top: 12px; font-size: 14px; color: var(--vp-c-text-2); }
```

### markdown-it

```js
import MarkdownIt from 'markdown-it'
import { brandDiagrams } from 'brand-diagrams/markdown-it'

const md = new MarkdownIt().use(brandDiagrams) // the default theme, lime palette
```

Options: `theme`, `lang` (the fence name, default `mermaid`), `requireDescription` (default
`true`) and `styles` (`'inline'`, the default, puts the stylesheet in each SVG; `'external'`
leaves it out for a page that includes `themeCss(theme)`). A diagram that cannot be drawn throws `DiagramError` with the file, the line and the
reason, so a docs build fails instead of shipping a broken figure.

### Node

```js
import { render, figure, createTheme } from 'brand-diagrams'

const { svg, title, desc, width, height } = render(source, createTheme({ palette: 'ember' }))
const html = figure(source, theme) // <figure> with the SVG and the description as caption
```

## Writing diagrams

Plain Mermaid flowchart syntax (`flowchart LR`, `TD`, subgraphs, `-->`, `-.->`, `==>`,
`-->|label|`), plus:

| Write | Means |
| --- | --- |
| `accTitle: ...` and `accDescr: ...` | Required. The SVG's `<title>` and `<desc>`; the description is also the visible caption. Backticks in it become code. |
| `A["title<br>subtitle"]` | The first line is the title, the rest a mono subtitle. |
| `%% icon A=ingest B=query` | Icons from the theme's set. A Mermaid comment, so other renderers ignore it. |
| `A:::subject` or `class A subject` | The node the diagram is about: the accent fill. One per diagram reads best. |
| `A:::ext` | Outside the system (a client, an agent, a dashboard): an outline. |
| `A[("store")]` | A store: a tile with stacked lines. |
| `A ==> B` | The result path, in the palette's `result` color. |
| `A -.-> B` | A side path, dotted. |

`classDef`, `style` and `linkStyle` lines are ignored, so you can style the same source for
GitHub's Mermaid without changing the themed output.

## Themes

A theme is plain data. `createTheme(options)` starts from `tiles` (the default visual language),
takes a palette, and merges any overrides:

```js
import { createTheme } from 'brand-diagrams'

const theme = createTheme({
  palette: 'orchid', // lime, tide, ember, orchid, graphite, or a palette object
  node: { radius: 6, bars: 2 },
  edge: { width: 2, dash: '7 6' },
  layout: { maxWidth: 760 },
  caption: false,
  darkSelector: '[data-theme=dark]', // where the dark colors apply; default .dark
})
```

| Part | Keys |
| --- | --- |
| `palette` | `light` and `dark`, each with `bg`, `tile`, `text`, `muted`, `line`, `frame`, `result`, `accent`, `onAccent`, `onAccentMuted`, `bars` |
| `font` | `label`, `code` (CSS font stacks), `title`, `titleWeight`, `sub`, `edgeLabel`, `group` (sizes) |
| `node` | `radius`, `padX`, `height1`, `height2`, `lineGap`, `icon`, `iconGap`, `bars`, `barPitch`, `barPad` |
| `edge` | `width`, `frame`, `bend`, `arrow`, `gap`, `dash` |
| `layout` | `nodeNode`, `layers`, `edgeNode`, `edgeEdge`, `groupPad`, `groupTop`, `frameRadius`, `maxWidth`, `wrapAt` |
| `roles` | per role: which palette colors fill, outline and letter the tile |
| `icons` | name to the markup inside a 24 x 24 stroked `<svg>` |
| `metrics` | the two fonts' advance widths |

`accent` is a fill, never text on `bg`, so it can be light; `result` is a line on `bg` and must
read against it. The playground's "Copy theme code" writes the `createTheme` call for what you
picked.

### Your own icons

```js
import { iconsFromDir } from 'brand-diagrams/node'
import { createTheme, icons } from 'brand-diagrams'

const theme = createTheme({ icons: { ...icons, ...iconsFromDir('./design/icons') } })
```

Icons are 24 x 24 and stroked; their own stroke and fill attributes are dropped so the theme
colors them. The default set has 40 icons (`agent`, `store`, `catalog`, `query`, `stream`, ...;
see `icons/`).

### Your own fonts

Boxes are sized from advance widths, so other fonts need their widths:

```sh
pip install fonttools brotli
python3 scripts/metrics.py Label.woff2 Code.woff2 --label-weight 600 --code-weight 450 > metrics.js
```

Then `createTheme({ metrics, font: { label: "'Label', sans-serif", code: "'Code', monospace" } })`.

## Limits

Flowcharts only. Edge labels on a snaked chain sit above the line; very wide labels make rows
sparse. Layout is ELK's layered algorithm: dense graphs with many crossings stay dense.

## Develop

```sh
npm ci
npm test            # node --test
npm run site        # build the playground into site/dist
npm run site:serve  # and serve it on :8080
npm run icons       # regenerate src/icons.js from icons/
```

## License

MIT. Fonts: Outfit and Red Hat Mono, SIL Open Font License 1.1. Parsing by
[beautiful-mermaid](https://github.com/lukilabs/beautiful-mermaid) (MIT), layout by
[ELK](https://github.com/kieler/elkjs) (EPL 2.0).
