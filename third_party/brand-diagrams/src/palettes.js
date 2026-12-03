// Color palettes for the tiles theme. A palette is colors only, for a light and a dark page; the
// shapes, fonts and spacing stay the theme's. Every palette has the same keys:
//
//   bg            the page the diagram sits on (frame label plates)
//   tile          a component's fill
//   text, muted   titles; subtitles and edge labels
//   line, frame   edges; group frames and outlines
//   result        the result path (==>)
//   accent        the subject's fill; onAccent, onAccentMuted: its title and subtitle
//   bars          the log lines in a store
//
// accent is a fill, never text on bg, so it may be light; result is a line on bg and must read
// against it.

/** @typedef {{bg:string,tile:string,text:string,muted:string,line:string,frame:string,result:string,accent:string,onAccent:string,onAccentMuted:string,bars:string}} Colors */
/** @typedef {{name:string,label:string,light:Colors,dark:Colors}} Palette */

/** @type {Record<string, Palette>} */
export const palettes = {
  lime: {
    name: 'lime', label: 'Lime',
    light: { bg: '#f6f5ef', tile: '#e6e4da', text: '#15131c', muted: '#5c5968', line: '#15131c', frame: '#b9b6ab', result: '#3f5f0a', accent: '#c5f04a', onAccent: '#15131c', onAccentMuted: '#3b4a12', bars: '#a6a397' },
    dark: { bg: '#15131c', tile: '#24212e', text: '#f6f5ef', muted: '#a8a5b4', line: '#8a8797', frame: '#3d3949', result: '#c5f04a', accent: '#c5f04a', onAccent: '#15131c', onAccentMuted: '#3b4a12', bars: '#4a4658' },
  },
  tide: {
    name: 'tide', label: 'Tide',
    light: { bg: '#f3f6f7', tile: '#dfe7ea', text: '#0c1a22', muted: '#4b5d68', line: '#0c1a22', frame: '#aebdc5', result: '#0a6478', accent: '#6fd8e8', onAccent: '#0c1a22', onAccentMuted: '#1d4f5a', bars: '#9fb0b8' },
    dark: { bg: '#0b141a', tile: '#16232b', text: '#eef4f6', muted: '#9cb0ba', line: '#7f939d', frame: '#2c3d47', result: '#6fd8e8', accent: '#6fd8e8', onAccent: '#0c1a22', onAccentMuted: '#1d4f5a', bars: '#3a4d58' },
  },
  ember: {
    name: 'ember', label: 'Ember',
    light: { bg: '#f8f4ee', tile: '#ebe3d8', text: '#1d1410', muted: '#6a5a50', line: '#1d1410', frame: '#c4b6a6', result: '#a3410f', accent: '#ff9a5a', onAccent: '#1d1410', onAccentMuted: '#6b2c0b', bars: '#b4a596' },
    dark: { bg: '#18120f', tile: '#28201b', text: '#f8f1ea', muted: '#b4a398', line: '#94857b', frame: '#43362e', result: '#ff9a5a', accent: '#ff9a5a', onAccent: '#1d1410', onAccentMuted: '#6b2c0b', bars: '#55463c' },
  },
  orchid: {
    name: 'orchid', label: 'Orchid',
    light: { bg: '#f6f4f8', tile: '#e6e1ee', text: '#17121f', muted: '#5f5670', line: '#17121f', frame: '#bdb3cc', result: '#6a3fb0', accent: '#cdb2ff', onAccent: '#17121f', onAccentMuted: '#4a2d7a', bars: '#aaa0ba' },
    dark: { bg: '#131019', tile: '#221d2c', text: '#f4f0f9', muted: '#aaa1b8', line: '#8c849a', frame: '#3a3348', result: '#cdb2ff', accent: '#cdb2ff', onAccent: '#17121f', onAccentMuted: '#4a2d7a', bars: '#4a4258' },
  },
  graphite: {
    name: 'graphite', label: 'Graphite',
    light: { bg: '#f5f5f4', tile: '#e5e5e3', text: '#141414', muted: '#5b5b58', line: '#141414', frame: '#b8b8b4', result: '#141414', accent: '#ffd23f', onAccent: '#141414', onAccentMuted: '#5c4a00', bars: '#a8a8a4' },
    dark: { bg: '#121212', tile: '#222222', text: '#f2f2f0', muted: '#a6a6a2', line: '#8a8a86', frame: '#3a3a38', result: '#ffd23f', accent: '#ffd23f', onAccent: '#141414', onAccentMuted: '#5c4a00', bars: '#474745' },
  },
}

/** The keys every palette theme must define. */
export const colorKeys = Object.keys(palettes.lime.light)
