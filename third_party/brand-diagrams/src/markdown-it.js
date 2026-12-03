// markdown-it plugin: ```mermaid fences become themed SVG figures when the page is rendered.
//
//   import { brandDiagrams } from 'brand-diagrams/markdown-it'
//   md.use(brandDiagrams, { theme: createTheme({ palette: 'tide' }) })
//
// In VitePress pass styles: 'external' and add themeCss(theme) to the head: VitePress compiles
// pages as Vue templates, which drop <style> elements, so an SVG that carries its own stylesheet
// renders unstyled (black) after client-side navigation:
//
//   head: [['style', {}, themeCss(theme)]],
//   markdown: { config: (md) => md.use(brandDiagrams, { theme, styles: 'external' }) },
//
// No script runs in the browser: the page gets inline SVG and a caption. A diagram that cannot be
// drawn fails the render with the file, the line and the reason.

import { figure, DiagramError } from './render.js'
import { tiles } from './theme.js'

/**
 * @param {import('markdown-it').default} md
 * @param {{ theme?: typeof tiles, lang?: string, requireDescription?: boolean, styles?: 'inline' | 'external' }} [options]
 */
export function brandDiagrams(md, options = {}) {
  const theme = options.theme ?? tiles
  const lang = options.lang ?? 'mermaid'
  const cache = new Map()
  const fence = md.renderer.rules.fence
  md.renderer.rules.fence = (tokens, idx, opts, env, self) => {
    const token = tokens[idx]
    if (token.info.trim().split(/\s+/)[0] !== lang) return fence(tokens, idx, opts, env, self)
    if (!cache.has(token.content)) {
      try {
        cache.set(token.content, figure(token.content, theme, options))
      } catch (err) {
        if (!(err instanceof DiagramError)) throw err
        const where = `${env?.relativePath ?? env?.path ?? 'markdown'}:${(token.map?.[0] ?? 0) + 1}`
        throw new DiagramError(`diagram at ${where}: ${err.message}`)
      }
    }
    return cache.get(token.content)
  }
}

export default brandDiagrams
