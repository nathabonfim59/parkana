// Node helpers: load an icon set from a directory of SVG files.
import { readdirSync, readFileSync } from 'node:fs'
import { iconMarkup } from './icon-markup.js'

/**
 * Icons from a directory: each name.svg (24 x 24, stroked) as `name`. Their own stroke and fill
 * attributes are dropped so the theme colors them.
 * @param {string | URL} dir
 * @returns {Record<string, string>}
 */
export function iconsFromDir(dir) {
  const base = dir instanceof URL ? dir : new URL(`file://${dir.endsWith('/') ? dir : dir + '/'}`)
  return Object.fromEntries(readdirSync(base).filter((f) => f.endsWith('.svg')).sort()
    .map((f) => [f.slice(0, -4), iconMarkup(readFileSync(new URL(f, base), 'utf8'))]))
}
