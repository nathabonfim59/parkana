// Mermaid flowchart source to an accessible, themed SVG, with no browser and no DOM.
//
// beautiful-mermaid's parser reads the flowchart, ELK lays it out with boxes measured in the
// theme's own fonts, and this file draws every shape from the theme. It runs the same in Node and
// in a browser, and the same source and theme always give the same bytes.
//
// What a source can say, beyond plain Mermaid flowchart syntax:
//   accTitle: / accDescr:     required: the SVG's <title> and <desc>, and the figure's caption
//   A["ingester<br>WAL"]      a title, and a second line drawn as a mono subtitle
//   %% icon A=ingest B=query  icons from the theme's set (a comment, so Mermaid ignores it)
//   A:::subject, class A ext  roles: subject (what the diagram is about), ext (outside the
//                             system); a [(cylinder)] node is a store. classDef is ignored, so it
//                             can style the same source where Mermaid renders it (GitHub).
//   A ==> B, A -.-> B         the result path; a side path. A -->|label| B labels an edge.

import { parseMermaid } from 'beautiful-mermaid'
import { layout } from './elk.js'

/** A diagram that cannot be drawn; the message names what to fix in the source. */
export class DiagramError extends Error {
  constructor(message) {
    super(message)
    this.name = 'DiagramError'
  }
}

const esc = (s) => String(s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;')
const n = (v) => +(+v).toFixed(2)
const BR = /<br\s*\/?>|\n/i
const lines = (s) => s.split(BR)

/** FNV-1a, 32 bits, as hex: a short stable id from the source and theme. */
function hash(s) {
  let h = 0x811c9dc5
  for (let i = 0; i < s.length; i++) h = Math.imul(h ^ s.charCodeAt(i), 0x01000193)
  return (h >>> 0).toString(16).padStart(8, '0')
}

/** Width of a string in px, from the theme's advance widths. */
function measurer(metrics) {
  return (text, face, size) => {
    const t = metrics[face]
    let w = 0
    for (const ch of text) w += t[ch] ?? t.n
    return (w / 1000) * size
  }
}

/**
 * Take what is ours out of the source: the accessibility lines and the icon comments. The rest
 * goes to the parser.
 */
export function split(source) {
  let title = '', desc = ''
  const icon = new Map()
  const out = []
  const src = source.replace(/\r\n/g, '\n').split('\n')
  for (let i = 0; i < src.length; i++) {
    const t = src[i].trim()
    let m
    if ((m = t.match(/^accTitle\s*:\s*(.+)$/))) { title = m[1].trim(); continue }
    if ((m = t.match(/^accDescr\s*:\s*(.+)$/))) { desc = m[1].trim(); continue }
    if (/^accDescr\s*\{/.test(t)) {
      const body = [t.replace(/^accDescr\s*\{/, '')]
      while (!body.at(-1).includes('}') && i + 1 < src.length) body.push(src[++i].trim())
      desc = body.join(' ').replace(/\}.*$/, '').replace(/\s+/g, ' ').trim()
      continue
    }
    if ((m = t.match(/^%%\s*icons?\s+(.+)$/))) {
      for (const pair of m[1].split(/[\s,]+/).filter(Boolean)) {
        const [id, name] = pair.split('=')
        if (!id || !name) throw new DiagramError(`icon comment: write %% icon node=name, not ${pair}`)
        icon.set(id, name)
      }
      continue
    }
    if (t.startsWith('%%') || /^classDef\s/.test(t) || /^(style|linkStyle)\s/.test(t)) continue
    out.push(src[i])
  }
  return { title, desc, icon, body: out.join('\n') }
}

/** The polyline through pts with each corner rounded to radius r, as far as its segments allow. */
function path(pts, r) {
  let d = `M${n(pts[0].x)} ${n(pts[0].y)}`
  for (let i = 1; i < pts.length - 1; i++) {
    const p = pts[i - 1], c = pts[i], q = pts[i + 1]
    const l1 = Math.hypot(c.x - p.x, c.y - p.y), l2 = Math.hypot(q.x - c.x, q.y - c.y)
    const k = Math.min(r, l1 / 2, l2 / 2)
    if (k < 0.5) { d += ` L${n(c.x)} ${n(c.y)}`; continue }
    const a = { x: c.x - ((c.x - p.x) / l1) * k, y: c.y - ((c.y - p.y) / l1) * k }
    const b = { x: c.x + ((q.x - c.x) / l2) * k, y: c.y + ((q.y - c.y) / l2) * k }
    d += ` L${n(a.x)} ${n(a.y)} Q${n(c.x)} ${n(c.y)} ${n(b.x)} ${n(b.y)}`
  }
  const l = pts.at(-1)
  return d + ` L${n(l.x)} ${n(l.y)}`
}

/** The class every SVG drawn with this theme carries: the scope of its stylesheet. */
export function themeClass(theme) {
  return 'bd-t-' + hash(JSON.stringify([theme.name, theme.palette, theme.font, theme.edge, theme.roles, theme.darkSelector ?? '.dark']))
}

/**
 * The stylesheet for every diagram drawn with this theme: palette colors as custom properties,
 * light and then dark under theme.darkSelector. With `styles: 'external'` the SVGs carry no
 * <style> and the page must include this once, for example in its <head>.
 */
export function themeCss(theme) {
  return css(theme, themeClass(theme))
}

function css(theme, cls) {
  const vars = (t) => Object.entries(t).map(([k, v]) => `--${k}:${v}`).join(';')
  const { font: f, edge: e } = theme
  const c = `.${cls}`
  const dark = theme.darkSelector ?? '.dark'
  return [
    `${c}{${vars(theme.palette.light)}}`,
    `${dark} ${c}{${vars(theme.palette.dark)}}`,
    `${c} text{font-family:${f.label};font-size:${f.title}px;font-weight:${f.titleWeight};dominant-baseline:central}`,
    `${c} .s{font-family:${f.code};font-size:${f.sub}px;font-weight:450}`,
    `${c} .l{font-family:${f.code};font-size:${f.edgeLabel}px;font-weight:450;fill:var(--muted)}`,
    `${c} .e{fill:none;stroke:var(--line);stroke-width:${e.width};stroke-linecap:round;stroke-linejoin:round}`,
    `${c} .e.dotted{stroke-dasharray:${e.dash}}`,
    `${c} .e.thick{stroke:var(--result)}`,
    `${c} .gf{fill:none;stroke:var(--frame);stroke-width:${e.frame};stroke-linecap:round}`,
    `${c} .gp{fill:var(--bg)}`,
    `${c} .gl{font-family:${f.code};font-size:${f.group}px;font-weight:500;fill:var(--muted);text-anchor:middle}`,
    `${c} .i{fill:none;stroke-width:2;stroke-linecap:round;stroke-linejoin:round}`,
    `${c} .b{stroke-linecap:round}`,
    ...Object.entries(theme.roles).map(([role, r]) => [
      `${c} .${role}>.t{fill:${r.fill ? `var(--${r.fill})` : 'none'};stroke:${r.stroke ? `var(--${r.stroke})` : 'none'};stroke-width:${e.frame}}`,
      `${c} .${role} text{fill:var(--${r.text})}`,
      `${c} .${role} .s{fill:var(--${r.sub})}`,
      `${c} .${role} .i{stroke:var(--${r.icon})}`,
      `${c} .${role} .b{stroke:var(--${r.bars ?? r.sub})}`,
    ].join('\n')),
  ].join('\n')
}

/**
 * A chain laid out as a snake: rows packed to the column's width, the first left to right, the
 * next right to left, each row spread over the full width; the edge that leaves a row drops
 * straight down into the next. Returns the shape ELK returns.
 */
function snake(order, nodes, edges, theme, measure) {
  const { layout: L, font: f, edge: ek } = theme
  const edgeOf = new Map(edges.map((e, i) => [e.source, i]))
  const labelW = (i) => (edges[i]?.label ? Math.max(...lines(edges[i].label).map((l) => measure(l, 'code', f.edgeLabel))) : 0)
  const gapAfter = (id) => Math.max(L.layers, labelW(edgeOf.get(id)) + 2 * ek.arrow + 16)
  // The fewest rows whose widest row fits, with the nodes spread evenly over them.
  let rows
  for (let count = 1; count <= order.length; count++) {
    const per = Math.ceil(order.length / count)
    rows = []
    for (let i = 0; i < order.length; i += per) rows.push(order.slice(i, i + per))
    const widths = rows.map((r) => r.reduce((w, id, j) => w + nodes.get(id).width + (j < r.length - 1 ? gapAfter(id) : 0), 0))
    if (Math.max(...widths) <= L.maxWidth - 16 || per === 1) break
  }
  const pad = 8
  const widths = rows.map((r) => r.reduce((w, id) => w + nodes.get(id).width, 0))
  const minGaps = rows.map((r) => r.slice(0, -1).reduce((w, id) => w + gapAfter(id), 0))
  const W = Math.max(...widths.map((w, i) => w + minGaps[i]))
  const children = [], pos = new Map()
  let y = pad
  rows.forEach((r, ri) => {
    const h = Math.max(...r.map((id) => nodes.get(id).height))
    const extra = r.length > 1 ? (W - widths[ri] - minGaps[ri]) / (r.length - 1) : 0
    const ltr = ri % 2 === 0
    let x = ltr ? pad : pad + W
    for (const id of r) {
      const nd = nodes.get(id)
      const p = { id, x: ltr ? x : x - nd.width, y: y + (h - nd.height) / 2, width: nd.width, height: nd.height, row: ri, ltr }
      children.push(p); pos.set(id, p)
      x = ltr ? x + nd.width + gapAfter(id) + extra : x - nd.width - gapAfter(id) - extra
    }
    y += h + L.layers + 8
  })
  const H = y - L.layers - 8 + pad
  const out = edges.map((e, i) => {
    const a = pos.get(e.source), b = pos.get(e.target)
    const label = e.label ? [{ text: e.label, width: labelW(i), height: lines(e.label).length * f.edgeLabel * 1.4 }] : []
    let sec
    if (a.row === b.row) {
      const y0 = Math.max(a.y, b.y) + Math.min(nodes.get(e.source).head, nodes.get(e.target).head) / 2
      const x0 = a.ltr ? a.x + a.width : a.x, x1 = a.ltr ? b.x : b.x + b.width
      sec = { startPoint: { x: x0, y: y0 }, endPoint: { x: x1, y: y0 } }
      for (const l of label) { l.x = (x0 + x1) / 2 - l.width / 2; l.y = y0 - l.height - 4 }
    } else {
      // Down into the next row: straight through the middle of where the boxes overlap.
      const lo = Math.max(a.x, b.x), hi = Math.min(a.x + a.width, b.x + b.width)
      const straight = hi - lo > 2 * ek.bend
      const sx = straight ? (lo + hi) / 2 : a.x + a.width / 2, tx = straight ? sx : b.x + b.width / 2
      const sy = a.y + a.height, ty = b.y, my = (sy + ty) / 2
      sec = { startPoint: { x: sx, y: sy }, bendPoints: straight ? [] : [{ x: sx, y: my }, { x: tx, y: my }], endPoint: { x: tx, y: ty } }
      for (const l of label) { l.x = Math.max(sx, tx) + 10; l.y = my - l.height / 2 }
    }
    return { sections: [sec], labels: label }
  })
  return { width: W + 2 * pad, height: H, children, edges: out }
}

const DIRECTION = { LR: 'RIGHT', RL: 'LEFT', TD: 'DOWN', TB: 'DOWN', BT: 'UP' }

/**
 * Render one diagram.
 * @param {string} source Mermaid flowchart source, with accTitle and accDescr.
 * @param {typeof import('./theme.js').tiles} theme
 * @param {{ requireDescription?: boolean, styles?: 'inline' | 'external' }} [options]
 *   styles: 'inline' (default) puts the stylesheet in the SVG; 'external' leaves it out, for a
 *   page that includes themeCss(theme) itself.
 * @returns {{ id: string, title: string, desc: string, svg: string, width: number, height: number }}
 */
export function render(source, theme, options = {}) {
  const { title, desc, icon: iconOf, body } = split(source)
  if (options.requireDescription !== false) {
    if (!title) throw new DiagramError('missing accTitle: a short name for the diagram')
    if (!desc) throw new DiagramError('missing accDescr: one or two sentences that say what the diagram shows')
  }
  const measure = measurer(theme.metrics)
  const id = 'bd-' + hash(theme.name + '\0' + JSON.stringify(theme.palette) + '\0' + JSON.stringify([theme.node, theme.edge, theme.layout, theme.font]) + '\0' + source)
  let g
  try {
    g = parseMermaid(body)
  } catch (err) {
    throw new DiagramError(`mermaid: ${err.message}`)
  }
  if (!g.nodes || !g.edges || !g.subgraphs) throw new DiagramError('only flowcharts are supported')
  const { font: f, node: k, edge: ek, layout: L } = theme

  // Nodes as drawn: role, icon, title, subtitle and size, measured in the theme's fonts.
  const nodes = new Map()
  for (const [nid, nd] of g.nodes) {
    const cls = g.classAssignments.get(nid)
    const role = nd.shape === 'cylinder' && !cls ? 'store' : (cls ?? 'default')
    if (!theme.roles[role]) throw new DiagramError(`node ${nid}: unknown role ${cls}: use ${Object.keys(theme.roles).filter((r) => r !== 'default' && r !== 'store').join(', ')}`)
    const ic = iconOf.get(nid)
    if (ic && !theme.icons[ic]) throw new DiagramError(`node ${nid}: no icon ${ic} in the theme`)
    const [ttl, ...rest] = lines(nd.label.trim())
    const sub = rest.join(' ').trim()
    const tw = Math.max(measure(ttl, 'label', f.title), sub ? measure(sub, 'code', f.sub) : 0)
    const head = sub ? k.height2 : k.height1
    const store = nd.shape === 'cylinder' && k.bars > 0
    nodes.set(nid, {
      ic, title: ttl, sub, role, store, head,
      width: Math.ceil(k.padX * 2 + (ic ? k.icon + k.iconGap : 0) + tw),
      height: head + (store ? k.bars * k.barPitch + k.barPad : 0),
    })
  }
  for (const nid of iconOf.keys()) if (!nodes.has(nid)) throw new DiagramError(`icon comment names ${nid}, which is not a node`)

  // ELK graph: subgraphs are compound nodes with the root's spacing, edge points come back in
  // root coordinates, and edge labels carry their real size so ELK keeps them clear.
  const spacing = {
    'elk.spacing.nodeNode': String(L.nodeNode),
    'elk.layered.spacing.nodeNodeBetweenLayers': String(L.layers),
    'elk.spacing.edgeNode': String(L.edgeNode),
    'elk.layered.spacing.edgeNodeBetweenLayers': String(L.edgeNode),
    'elk.spacing.edgeEdge': String(L.edgeEdge),
    'elk.layered.spacing.edgeEdgeBetweenLayers': String(L.edgeEdge),
  }
  const owner = new Set()
  const elkNode = (nid) => ({ id: nid, width: nodes.get(nid).width, height: nodes.get(nid).height })
  const compound = (sg) => {
    for (const c of sg.nodeIds) owner.add(c)
    return {
      id: sg.id,
      layoutOptions: { 'elk.padding': `[top=${L.groupTop},left=${L.groupPad},bottom=${L.groupPad},right=${L.groupPad}]`, ...spacing },
      children: [...sg.nodeIds.map(elkNode), ...sg.children.map(compound)],
    }
  }
  const groups = g.subgraphs.map(compound)
  const free = [...nodes.keys()].filter((nid) => !owner.has(nid))
  const outs = new Set(g.edges.map((e) => e.source)), ins = new Set(g.edges.map((e) => e.target))
  const chain = g.subgraphs.length === 0 && g.edges.length === nodes.size - 1 &&
    outs.size === g.edges.length && ins.size === g.edges.length && nodes.size >= L.wrapAt
  const graph = (direction) => ({
    id: 'root',
    layoutOptions: {
      'elk.algorithm': 'layered',
      'elk.direction': direction,
      'elk.json.edgeCoords': 'ROOT',
      'elk.hierarchyHandling': 'INCLUDE_CHILDREN',
      'elk.edgeRouting': 'ORTHOGONAL',
      'elk.layered.nodePlacement.strategy': 'NETWORK_SIMPLEX',
      'elk.spacing.edgeLabel': '6',
      'elk.edgeLabels.inline': 'false',
      'elk.padding': '[top=8,left=8,bottom=8,right=8]',
      ...spacing,
    },
    children: [...free.map(elkNode), ...groups],
    edges: g.edges.map((e, i) => ({
      id: `e${i}`,
      sources: [e.source],
      targets: [e.target],
      labels: e.label ? [{
        id: `e${i}l`, text: e.label,
        width: Math.ceil(Math.max(...lines(e.label).map((l) => measure(l, 'code', f.edgeLabel)))),
        height: Math.ceil(lines(e.label).length * f.edgeLabel * 1.4),
      }] : [],
    })),
  })

  // Fit the column. The source's direction wins if it fits. A chain that does not fit becomes a
  // snake of rows; anything else tries the other direction and keeps the narrower layout.
  const dir = DIRECTION[g.direction] ?? 'DOWN'
  let laid
  try {
    laid = layout(graph(dir))
    if (laid.width > L.maxWidth) {
      if (chain) {
        const next = new Map(g.edges.map((e) => [e.source, e.target]))
        const order = [[...nodes.keys()].find((nid) => !ins.has(nid))]
        while (next.has(order.at(-1))) order.push(next.get(order.at(-1)))
        if (order.length === nodes.size) laid = snake(order, nodes, g.edges, theme, measure)
      } else {
        const other = layout(graph(dir === 'RIGHT' || dir === 'LEFT' ? 'DOWN' : 'RIGHT'))
        if (other.width < laid.width) laid = other
      }
    }
  } catch (err) {
    throw new DiagramError(`layout: ${err.message}`)
  }

  // Absolute positions of nodes and frames.
  const at = new Map(), frames = []
  const walk = (c, ox, oy) => {
    for (const ch of c.children ?? []) {
      const x = ox + ch.x, y = oy + ch.y
      if (nodes.has(ch.id)) at.set(ch.id, { x, y, w: ch.width, h: ch.height })
      else { frames.push({ id: ch.id, x, y, w: ch.width, h: ch.height }); walk(ch, x, y) }
    }
  }
  walk(laid, 0, 0)

  const out = []
  // A frame's name sits on its top edge, half above it: the canvas leaves room for that.
  const top = frames.some((fr) => fr.y < f.group) ? f.group : 0
  const W = n(laid.width), H = n(laid.height + top)
  const scope = themeClass(theme)
  out.push(`<svg xmlns="http://www.w3.org/2000/svg" class="bd ${scope} ${id}" viewBox="0 ${-top} ${W} ${H}" width="${W}" height="${H}" role="img" aria-labelledby="${id}-t ${id}-d">`)
  out.push(`<title id="${id}-t">${esc(title)}</title><desc id="${id}-d">${esc(desc.replace(/`/g, ''))}</desc>`)
  // A stylesheet inside the SVG keeps it self-contained, but some hosts drop <style> elements
  // from markup (Vue templates do, so VitePress pages lose it on client-side navigation): there,
  // use styles: 'external' and put themeCss(theme) in the page once.
  if (options.styles !== 'external') out.push(`<style>${css(theme, scope)}</style>`)

  // Frames: a stroke with a gap at the top left where the group's name goes.
  const labelOf = new Map(g.subgraphs.flatMap(function all(s) { return [[s.id, s.label], ...s.children.flatMap(all)] }))
  const names = [] // drawn after the edges, on a plate, so no line runs through a name
  for (const fr of frames) {
    const label = labelOf.get(fr.id) ?? fr.id
    const r = L.frameRadius, lw = measure(label, 'code', f.group) + 20, cx = fr.x + r + 6 + lw / 2
    const x0 = fr.x, y0 = fr.y, x1 = fr.x + fr.w, y1 = fr.y + fr.h
    out.push(`<path class="gf" d="M${n(cx + lw / 2)} ${n(y0)} H${n(x1 - r)} Q${n(x1)} ${n(y0)} ${n(x1)} ${n(y0 + r)} V${n(y1 - r)} Q${n(x1)} ${n(y1)} ${n(x1 - r)} ${n(y1)} H${n(x0 + r)} Q${n(x0)} ${n(y1)} ${n(x0)} ${n(y1 - r)} V${n(y0 + r)} Q${n(x0)} ${n(y0)} ${n(x0 + r)} ${n(y0)} H${n(cx - lw / 2)}"/>`)
    names.push(`<rect class="gp" x="${n(cx - lw / 2 + 4)}" y="${n(y0 - f.group * 0.7)}" width="${n(lw - 8)}" height="${n(f.group * 1.4)}"/><text class="gl" x="${n(cx)}" y="${n(y0)}">${esc(label)}</text>`)
  }

  // Edges: thick round-capped lines, rounded bends, an open chevron that stops short of the box.
  const a = ek.arrow
  const head = (tip, prev) => {
    const dx = tip.x - prev.x, dy = tip.y - prev.y, l = Math.hypot(dx, dy) || 1
    const ux = dx / l, uy = dy / l
    const t = { x: tip.x - ux * ek.gap, y: tip.y - uy * ek.gap }
    const bx = t.x - ux * a, by = t.y - uy * a
    return { t, d: `M${n(bx - uy * a)} ${n(by + ux * a)} L${n(t.x)} ${n(t.y)} L${n(bx + uy * a)} ${n(by - ux * a)}` }
  }
  laid.edges.forEach((le, i) => {
    const e = g.edges[i]
    const cls = `e${e.style === 'dotted' ? ' dotted' : e.style === 'thick' ? ' thick' : ''}`
    for (const s of le.sections ?? []) {
      const pts = [s.startPoint, ...(s.bendPoints ?? []), s.endPoint]
      const heads = []
      if (e.hasArrowEnd) { const h = head(pts.at(-1), pts.at(-2)); pts[pts.length - 1] = h.t; heads.push(h.d) }
      if (e.hasArrowStart) { const h = head(pts[0], pts[1]); pts[0] = h.t; heads.push(h.d) }
      out.push(`<path class="${cls}" d="${path(pts, ek.bend)}"/>`)
      for (const d of heads) out.push(`<path class="${cls}" style="stroke-dasharray:none" d="${d}"/>`)
    }
    for (const lb of le.labels ?? []) {
      const ls = lines(lb.text), lh = f.edgeLabel * 1.4
      ls.forEach((l, j) => out.push(`<text class="l" x="${n(lb.x)}" y="${n(lb.y + lh / 2 + j * lh)}">${esc(l)}</text>`))
    }
  })
  out.push(...names)

  // Nodes: a tile, the icon, the title and the mono subtitle; a store adds log lines.
  for (const [nid, nd] of nodes) {
    const p = at.get(nid)
    const parts = [`<rect class="t" x="${n(p.x)}" y="${n(p.y)}" width="${n(p.w)}" height="${n(p.h)}" rx="${k.radius}"/>`]
    let tx = p.x + k.padX
    const cy = p.y + nd.head / 2
    if (nd.ic) {
      parts.push(`<g class="i" transform="translate(${n(tx)} ${n(cy - k.icon / 2)}) scale(${n(k.icon / 24)})">${theme.icons[nd.ic]}</g>`)
      tx += k.icon + k.iconGap
    }
    if (nd.sub) {
      parts.push(`<text x="${n(tx)}" y="${n(cy - k.lineGap)}">${esc(nd.title)}</text>`)
      parts.push(`<text class="s" x="${n(tx)}" y="${n(cy + k.lineGap + 1)}">${esc(nd.sub)}</text>`)
    } else parts.push(`<text x="${n(tx)}" y="${n(cy)}">${esc(nd.title)}</text>`)
    if (nd.store) {
      // Log lines: rounded bars on one pitch (the gap half the stroke), the last one short.
      const bw = p.w - 2 * k.padX, sw = (k.barPitch * 2) / 3
      for (let j = 0; j < k.bars; j++) {
        const y = p.y + nd.head + j * k.barPitch + sw / 2
        const len = (j === k.bars - 1 ? 0.5 : [1, 0.8, 0.92][j % 3]) * bw
        parts.push(`<line class="b" x1="${n(p.x + k.padX + sw / 2)}" y1="${n(y)}" x2="${n(p.x + k.padX + len - sw / 2)}" y2="${n(y)}" stroke-width="${n(sw)}"/>`)
      }
    }
    out.push(`<g class="${nd.role}">${parts.join('')}</g>`)
  }
  out.push('</svg>')
  return { id, title, desc, svg: out.join(''), width: W, height: H }
}

/**
 * The figure a page shows: the SVG, and its description as the caption when the theme shows
 * captions. Backticks in the description become <code>.
 */
export function figure(source, theme, options) {
  const { svg, desc, id } = render(source, theme, options)
  if (theme.caption === false || !desc) return `<figure class="bd-figure">${svg}</figure>`
  return `<figure class="bd-figure" aria-describedby="${id}-c">${svg}<figcaption id="${id}-c">${esc(desc).replace(/`([^`]+)`/g, '<code>$1</code>')}</figcaption></figure>`
}
