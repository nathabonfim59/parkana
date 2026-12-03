// The tiles theme: the visual language every diagram is drawn in. Components are filled tiles
// with an icon, a title and a mono subtitle; the one node a diagram is about takes the accent;
// what is outside the system is an outline; a store carries log lines; edges are thick lines with
// round caps and rounded bends. A theme is plain data: render.js holds no look of its own.

import { icons } from './icons.js'
import { metrics } from './metrics.js'
import { palettes, colorKeys } from './palettes.js'

/** @typedef {import('./palettes.js').Palette} Palette */

export const tiles = {
  name: 'tiles',
  palette: palettes.lime,
  // Icons by name, the markup inside a 24 x 24 <svg>; `%% icon id=name` picks one for a node.
  icons,
  // Advance widths of the two fonts in thousandths of an em (scripts/metrics.py).
  metrics,
  font: {
    // The page must load these fonts; the stacks fall back to system fonts.
    label: "'Outfit Variable', Outfit, ui-sans-serif, system-ui, sans-serif",
    code: "'Red Hat Mono Variable', 'Red Hat Mono', ui-monospace, monospace",
    title: 15,
    titleWeight: 600,
    sub: 12,
    edgeLabel: 12,
    group: 12,
  },
  node: {
    radius: 10,
    padX: 16,
    height1: 48, // one line
    height2: 60, // title and subtitle
    lineGap: 9, // from the middle to each line's centre
    icon: 20,
    iconGap: 10,
    bars: 3, // log lines in a store; 0 for none
    barPitch: 9, // stroke 6, gap 3
    barPad: 12,
  },
  edge: {
    width: 2.5,
    frame: 2,
    bend: 12,
    arrow: 6, // half the chevron's width
    gap: 3, // between the chevron's tip and the box
    dash: '0.1 6', // a side path: round dots
  },
  layout: {
    nodeNode: 28,
    layers: 48,
    edgeNode: 16,
    edgeEdge: 14,
    groupPad: 18,
    groupTop: 26,
    frameRadius: 14,
    maxWidth: 688, // the column: a wider layout is tried in another shape first
    wrapAt: 5, // a chain of this many nodes or more may snake into rows
  },
  // Node roles, set with `A:::role` or `class A role`; a [(cylinder)] node with no role is a
  // store. Each names the palette colors of the tile, the title, the subtitle and the icon.
  roles: {
    default: { fill: 'tile', text: 'text', sub: 'muted', icon: 'text' },
    store: { fill: 'tile', text: 'text', sub: 'muted', icon: 'text', bars: 'bars' },
    subject: { fill: 'accent', text: 'onAccent', sub: 'onAccentMuted', icon: 'onAccent', bars: 'onAccentMuted' },
    ext: { stroke: 'frame', text: 'text', sub: 'muted', icon: 'muted' },
  },
  // Show each diagram's accDescr as a visible caption under it (it is always in the SVG).
  caption: true,
}

const merge = (a, b) => {
  if (!b) return a
  const out = { ...a }
  for (const [k, v] of Object.entries(b)) {
    out[k] = v && typeof v === 'object' && !Array.isArray(v) && a[k] && typeof a[k] === 'object' && k !== 'icons' && k !== 'metrics' && k !== 'palette'
      ? merge(a[k], v) : v
  }
  return out
}

/**
 * A theme: tiles, with a palette (a name from palettes.js or a Palette) and any overrides.
 * @param {{palette?: string|Palette, name?: string} & Record<string, any>} [options]
 */
export function createTheme(options = {}) {
  const { palette = 'lime', ...rest } = options
  const p = typeof palette === 'string' ? palettes[palette] : palette
  if (!p) throw new Error(`brand-diagrams: no palette ${palette}: use ${Object.keys(palettes).join(', ')}`)
  for (const mode of ['light', 'dark']) {
    const missing = colorKeys.filter((k) => !p[mode]?.[k])
    if (missing.length) throw new Error(`brand-diagrams: palette ${p.name ?? ''} ${mode} lacks ${missing.join(', ')}`)
  }
  return merge({ ...tiles, name: `tiles-${p.name ?? 'custom'}`, palette: p }, rest)
}
