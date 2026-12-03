// The docs' diagrams: ```mermaid fences drawn at build time by brand-diagrams
// (third_party/brand-diagrams) in Parkana's palette, with the Parkana icon set and the mark as
// the `parkana` icon. See docs/development/index.md for how to write one.
import { readFileSync, readdirSync } from 'node:fs'
import { createTheme, icons as base } from 'brand-diagrams'

const dir = new URL('../../design/system/project/assets/Icons/', import.meta.url)
const inner = (svg: string) =>
  svg
    .replace(/^[\s\S]*?<svg[^>]*>/, '')
    .replace(/<\/svg>\s*$/, '')
    .replace(/\s(stroke|stroke-width|stroke-linecap|stroke-linejoin|fill)="[^"]*"/g, '')
    .trim()
const parkanaIcons = Object.fromEntries(
  readdirSync(dir)
    .filter((f) => f.endsWith('.svg'))
    .map((f) => [f.slice(0, -4), inner(readFileSync(new URL(f, dir), 'utf8'))]),
)

/** Parkana's theme: the lime palette (the brand's own colors) and the brand icons. */
export const diagramTheme = createTheme({
  palette: 'lime',
  icons: { ...base, ...parkanaIcons },
})
