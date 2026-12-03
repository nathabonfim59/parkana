/** The markup inside an icon's <svg>, without the stroke and fill the theme sets instead. */
export function iconMarkup(svg) {
  return svg.replace(/^[\s\S]*?<svg[^>]*>/, '').replace(/<\/svg>\s*$/, '')
    .replace(/\s(stroke|stroke-width|stroke-linecap|stroke-linejoin|fill)="[^"]*"/g, '').trim()
}
